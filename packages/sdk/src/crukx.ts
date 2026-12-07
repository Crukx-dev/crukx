import { randomUUID } from "node:crypto";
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
  /** Stable for this run + step: pass it to APIs that deduplicate by idempotency key. */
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
const HOST = hostname();

export class Crukx {
  readonly #store: Store;
  readonly #tenant: string;
  readonly #onEvent: ((e: CrukxEvent) => void) | undefined;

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

    const owner = `${HOST}:${process.pid}:${randomUUID()}`;
    await this.#store.acquireRun(key, owner, LEASE_TTL_MS, isOwnerDead);
    const heartbeat = setInterval(() => {
      this.#store.renewLease(key, owner, LEASE_TTL_MS).catch(() => {});
    }, LEASE_TTL_MS / 3);
    heartbeat.unref();

    await this.#emit({ ...key, at: Date.now(), type: "run.started" });
    const seen = new Set<string>();
    const ctx: WorkflowContext = {
      workflow: key.workflow,
      runId: key.runId,
      version: key.version,
      step: (stepName, stepOptions, stepFn) =>
        this.#step(key, owner, forkKey, seen, stepName, stepOptions, stepFn),
    };

    try {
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
        const value = this.#reuse<T>(key, src, forkKey.runId);
        await this.#store.copyStep(key, owner, src);
        return value;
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
        canonicalize([key.tenant, key.workflow, key.version, key.runId, name]),
      ).slice(0, 32),
      reportUsage(u) {
        usage = addUsage(usage, u);
      },
    };
    const t0 = performance.now();
    let output: string;
    try {
      output = canonicalize({ value: await fn(s) });
    } catch (e) {
      const durationMs = Math.round(performance.now() - t0);
      const error = message(e);
      await this.#store.failStep(key, owner, name, error, durationMs);
      await this.#emit({
        ...key,
        at: Date.now(),
        type: "step.failed",
        step: name,
        attempt,
        durationMs,
        error,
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
    if (
      rec.output === null ||
      rec.outputHash === null ||
      sha256(rec.output) !== rec.outputHash
    ) {
      throw new IntegrityError(rec.name);
    }
    await this.#emit({
      ...key,
      at: Date.now(),
      type: "step.reused",
      step: rec.name,
      fromRunId,
      avoided: { durationMs: rec.durationMs, usage: rec.usage },
    });
    return (JSON.parse(rec.output) as { value: T }).value;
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

  async #emit(event: CrukxEvent) {
    await this.#store.recordEvent(event);
    if (!this.#onEvent) return;
    try {
      this.#onEvent(event);
    } catch (e) {
      console.error("[crukx] onEvent handler threw:", e);
    }
  }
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

/** A lease owner on this host whose process no longer exists can be taken over immediately. */
function isOwnerDead(owner: string): boolean {
  const [host, pidStr] = owner.split(":");
  const pid = Number(pidStr);
  if (host !== HOST || !Number.isInteger(pid) || pid === process.pid)
    return false;
  try {
    process.kill(pid, 0);
    return false;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "ESRCH";
  }
}
