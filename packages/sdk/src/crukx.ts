import { randomUUID } from "node:crypto";
import { readFileSync, readlinkSync } from "node:fs";
import { hostname } from "node:os";
import { join } from "node:path";
import {
  DuplicateStepError,
  IntegrityError,
  InvalidArgumentError,
  NonSerializableError,
  SideEffectUncertainError,
} from "./errors.js";
import { canonicalize, sha256 } from "./json.js";
import { Monitor } from "./monitor.js";
import {
  type CrukxEvent,
  type RunKey,
  type RunRecord,
  type SideEffectPolicy,
  SqliteStore,
  type StepRecord,
  type Store,
  type Usage,
} from "./store.js";

export interface CrukxOptions {
  /** SQLite file. Default: $CRUKX_DB or ./.crukx/state.db. Use ":memory:" for tests. */
  dbPath?: string;
  /** Custom storage adapter; overrides dbPath. */
  store?: Store;
  /** Isolation boundary. Every run and step key includes it. Default "default". */
  tenant?: string;
  /** Called for every run/step event. Exceptions thrown here are logged, never fail the workflow. */
  onEvent?: (event: CrukxEvent) => void;
  /**
   * Shows runs in your dashboard at https://crukx.dev/app/sdk. Default: $CRUKX_API_KEY.
   * Without a key nothing is sent. Sends names, timings, token counts and costs; never step
   * inputs, results or error messages. Pass "" to turn it off.
   */
  apiKey?: string;
}

export interface WorkflowOptions {
  /** Identity of this execution. Rerunning with the same runId resumes it. */
  runId: string;
  /** Bump when the workflow's logic changes; different versions never share results. Default "0". */
  version?: string;
  /** Reuse matching completed steps of another run of this workflow (same version) to branch from it. */
  forkFrom?: string;
}

export interface StepOptions {
  /** Everything the result depends on (prompt, model, parameters). Changing it re-executes the step. */
  input?: unknown;
  /** Bump when the step's code changes. */
  version?: string;
  /**
   * Declare that the step affects the outside world (sends email, charges a card, writes a file).
   * - "reuse-result": once completed, never execute again; return the recorded result.
   * - "execute-again": execute on every run.
   * Side-effecting steps are never reused from a fork.
   */
  sideEffect?: SideEffectPolicy;
}

export interface StepContext {
  /** 1 on the first execution of this step in this run, 2 on the next, ... */
  attempt: number;
  /** Stable for this run + step + input: pass it to APIs that deduplicate by idempotency key. */
  idempotencyKey: string;
  /** Report provider usage for this execution. Repeated calls are summed. */
  reportUsage(usage: Usage): void;
}

export interface WorkflowContext {
  readonly workflow: string;
  readonly runId: string;
  readonly version: string;
  step<T>(
    name: string,
    options: StepOptions,
    fn: (s: StepContext) => Promise<T> | T,
  ): Promise<T>;
}

export interface RunReport {
  run: RunRecord;
  steps: StepRecord[];
  events: CrukxEvent[];
}

const LEASE_TTL_MS = 30_000;
/**
 * Identifies this machine *and* PID namespace, so a lease from a dead process can be taken
 * over immediately only when we can actually see that process. Containers sharing a
 * hostname differ in boot id or PID namespace.
 */
const MACHINE = [
  hostname().replaceAll(":", "_"),
  readOr("/proc/sys/kernel/random/boot_id"),
  readOr("/proc/self/ns/pid", true).replace(/\D/g, ""),
].join("/");

export class Crukx {
  readonly #store: Store;
  readonly #tenant: string;
  readonly #onEvent: ((e: CrukxEvent) => void) | undefined;
  readonly #monitor: Monitor | undefined;

  constructor(options: CrukxOptions = {}) {
    this.#tenant = options.tenant ?? "default";
    nonEmpty("tenant", this.#tenant);
    this.#store =
      options.store ??
      new SqliteStore(
        options.dbPath ??
          process.env.CRUKX_DB ??
          join(process.cwd(), ".crukx", "state.db"),
      );
    this.#onEvent = options.onEvent;
    const apiKey = options.apiKey ?? process.env.CRUKX_API_KEY;
    if (apiKey) this.#monitor = new Monitor(apiKey);
  }

  async workflow<T>(
    name: string,
    options: WorkflowOptions,
    fn: (ctx: WorkflowContext) => Promise<T>,
  ): Promise<T> {
    nonEmpty("workflow name", name);
    nonEmpty("runId", options?.runId);
    const key: RunKey = {
      tenant: this.#tenant,
      workflow: name,
      version: options.version ?? "0",
      runId: options.runId,
    };
    if (options.forkFrom !== undefined) nonEmpty("forkFrom", options.forkFrom);
    const forkKey =
      options.forkFrom === undefined
        ? undefined
        : { ...key, runId: options.forkFrom };

    const owner = `${MACHINE}:${process.pid}:${randomUUID()}`;
    await this.#store.acquireRun(key, owner, LEASE_TTL_MS, isOwnerDead);
    const seen = new Set<string>();
    const ctx: WorkflowContext = {
      workflow: key.workflow,
      runId: key.runId,
      version: key.version,
      step: (stepName, stepOptions, stepFn) =>
        this.#step(key, owner, forkKey, seen, stepName, stepOptions, stepFn),
    };
    // Everything after acquiring the lease is inside try/finally, so the heartbeat
    // can never outlive this call and keep a run locked.
    const heartbeat = setInterval(() => {
      this.#store.renewLease(key, owner, LEASE_TTL_MS).catch(() => {});
    }, LEASE_TTL_MS / 3);
    heartbeat.unref();

    try {
      await this.#emit({ ...key, at: Date.now(), type: "run.started" });
      const result = await fn(ctx);
      await this.#store.finishRun(key, owner, "completed");
      await this.#emit({ ...key, at: Date.now(), type: "run.completed" });
      return result;
    } catch (e) {
      const error = message(e);
      // Lease may be lost; the run then stays "running" and is never reported as completed.
      await this.#store.finishRun(key, owner, "failed", error).catch(() => {});
      await this.#emit({ ...key, at: Date.now(), type: "run.failed", error });
      throw e;
    } finally {
      clearInterval(heartbeat);
      // Serverless platforms may freeze the process as soon as the caller responds.
      await this.#monitor?.flush();
    }
  }

  async #step<T>(
    key: RunKey,
    owner: string,
    forkKey: RunKey | undefined,
    seen: Set<string>,
    name: string,
    options: StepOptions,
    fn: (s: StepContext) => Promise<T> | T,
  ): Promise<T> {
    nonEmpty("step name", name);
    if (typeof fn !== "function")
      throw new InvalidArgumentError(`step "${name}": fn must be a function`);
    if (seen.has(name)) throw new DuplicateStepError(name);
    seen.add(name);
    const sideEffect = options?.sideEffect ?? null;
    if (
      sideEffect !== null &&
      sideEffect !== "reuse-result" &&
      sideEffect !== "execute-again"
    ) {
      throw new InvalidArgumentError(
        `step "${name}": sideEffect must be "reuse-result" or "execute-again"`,
      );
    }
    const inputHash = sha256(
      canonicalize({ input: options?.input, version: options?.version }),
    );

    const prev = await this.#store.getStep(key, name);
    if (prev && sideEffect !== "execute-again") {
      if (prev.status === "completed" && prev.inputHash === inputHash) {
        return this.#reuse<T>(key, prev, key.runId);
      }
      if (prev.status === "running" && sideEffect === "reuse-result") {
        throw new SideEffectUncertainError(name);
      }
    }
    if (!prev && forkKey && sideEffect === null) {
      const src = await this.#store.getStep(forkKey, name);
      if (
        src?.status === "completed" &&
        src.inputHash === inputHash &&
        src.sideEffect === null
      ) {
        verify(src);
        await this.#store.copyStep(key, owner, src);
        return this.#reuse<T>(key, src, forkKey.runId);
      }
    }

    const attempt = await this.#store.startStep(
      key,
      owner,
      name,
      inputHash,
      sideEffect,
    );
    let usage: Usage | null = null;
    const s: StepContext = {
      attempt,
      idempotencyKey: sha256(
        canonicalize([
          key.tenant,
          key.workflow,
          key.version,
          key.runId,
          name,
          inputHash,
        ]),
      ).slice(0, 32),
      reportUsage(u) {
        usage = addUsage(usage, u);
      },
    };
    const t0 = performance.now();
    let output: string;
    let ran = false;
    try {
      const value = await fn(s);
      ran = true;
      output = canonicalize({ value });
    } catch (e) {
      const durationMs = Math.round(performance.now() - t0);
      const error = message(e);
      // The effect of a "reuse-result" step already happened if fn returned; its result just
      // could not be stored. Leave the step "running" so a rerun raises
      // SideEffectUncertainError instead of repeating the effect.
      if (!(ran && sideEffect === "reuse-result")) {
        await this.#store.failStep(key, owner, name, error, durationMs, usage);
      }
      await this.#emit({
        ...key,
        at: Date.now(),
        type: "step.failed",
        step: name,
        attempt,
        durationMs,
        error,
        usage,
      });
      throw e;
    }
    const durationMs = Math.round(performance.now() - t0);
    await this.#store.completeStep(
      key,
      owner,
      name,
      output,
      sha256(output),
      durationMs,
      usage,
    );
    await this.#emit({
      ...key,
      at: Date.now(),
      type: "step.executed",
      step: name,
      attempt,
      durationMs,
      usage,
    });
    return (JSON.parse(output) as { value: T }).value;
  }

  async #reuse<T>(key: RunKey, rec: StepRecord, fromRunId: string): Promise<T> {
    const output = verify(rec);
    await this.#emit({
      ...key,
      at: Date.now(),
      type: "step.reused",
      step: rec.name,
      fromRunId,
      avoided: { durationMs: rec.durationMs, usage: rec.usage },
    });
    return (JSON.parse(output) as { value: T }).value;
  }

  /** Current state of a run: status, every step, and its event history. */
  async getRun(
    workflow: string,
    runId: string,
    version = "0",
  ): Promise<RunReport | undefined> {
    const key: RunKey = { tenant: this.#tenant, workflow, version, runId };
    const run = await this.#store.getRun(key);
    if (!run) return undefined;
    return {
      run,
      steps: await this.#store.listSteps(key),
      events: await this.#store.listEvents(key),
    };
  }

  close(): void {
    this.#store.close();
  }

  /** Telemetry never changes a workflow's outcome: failures here are logged, not thrown. */
  async #emit(event: CrukxEvent) {
    try {
      await this.#store.recordEvent(event);
    } catch (e) {
      console.error("[crukx] failed to record event:", event.type, e);
    }
    this.#monitor?.add(event);
    try {
      this.#onEvent?.(event);
    } catch (e) {
      console.error("[crukx] onEvent handler threw:", e);
    }
  }
}

/** Returns the stored output after checking it against its hash. */
function verify(rec: StepRecord): string {
  if (
    rec.output === null ||
    rec.outputHash === null ||
    sha256(rec.output) !== rec.outputHash
  ) {
    throw new IntegrityError(rec.name);
  }
  return rec.output;
}

function nonEmpty(what: string, v: unknown): asserts v is string {
  if (typeof v !== "string" || v.length === 0)
    throw new InvalidArgumentError(`${what} must be a non-empty string`);
}

function message(e: unknown): string {
  if (e instanceof NonSerializableError) return e.message;
  return e instanceof Error ? `${e.name}: ${e.message}` : String(e);
}

function addUsage(a: Usage | null, b: Usage): Usage {
  if (!a) return { ...b };
  const sum = (x?: number, y?: number) =>
    x === undefined && y === undefined ? undefined : (x ?? 0) + (y ?? 0);
  return {
    ...a,
    ...b,
    inputTokens: sum(a.inputTokens, b.inputTokens),
    outputTokens: sum(a.outputTokens, b.outputTokens),
    costUsd: sum(a.costUsd, b.costUsd),
  };
}

/** A lease owner on this machine and PID namespace whose process no longer exists can be taken over immediately. */
function isOwnerDead(owner: string): boolean {
  const [machine, pidStr] = owner.split(":");
  const pid = Number(pidStr);
  if (machine !== MACHINE || !Number.isInteger(pid) || pid === process.pid)
    return false;
  try {
    process.kill(pid, 0);
    return false;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "ESRCH";
  }
}

function readOr(path: string, link = false): string {
  try {
    return (link ? readlinkSync(path) : readFileSync(path, "utf8")).trim();
  } catch {
    return "";
  }
}
