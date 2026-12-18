import { randomUUID } from "node:crypto";
import { readFileSync, readlinkSync } from "node:fs";
import { hostname } from "node:os";
import { join } from "node:path";
import {
  DuplicateStepError,
  FatalStepError,
  IdempotencyConflictError,
  IdempotencyKeyInUseError,
  IntegrityError,
  InvalidArgumentError,
  NonSerializableError,
  SideEffectUncertainError,
  StepTimeoutError,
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
  /**
   * Purge completed runs older than this many days (and their steps/events).
   * Runs this retention on every workflow start. 0 or undefined disables it.
   */
  retentionDays?: number;
  /**
   * Max size of the `.crukx/` directory in bytes. When the directory exceeds it,
   * the oldest completed runs are evicted until it is back under the cap.
   * 0 or undefined disables it.
   */
  maxSizeBytes?: number;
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
  /**
   * A key naming this step's effect in your domain, e.g. `receipt:${orderId}`. Crukx records
   * the effect under the key, for the whole tenant: once a step with this key completed, any
   * step with the same key, in any run or workflow, returns the recorded result instead of
   * executing. Implies `sideEffect: "reuse-result"`. The same key with a different `input`
   * throws IdempotencyConflictError. `s.idempotencyKey` is then derived from this key, so it
   * stays the same across runs.
   */
  idempotencyKey?: string;
  /**
   * Declare that fn passes `s.idempotencyKey` to an API that deduplicates by it (Stripe, most
   * email APIs). An interrupted execution is then executed again, with the same key, instead
   * of raising SideEffectUncertainError: the API makes the repeat a no-op. Do not set it for
   * APIs without that guarantee. Needs `sideEffect: "reuse-result"` or `idempotencyKey`.
   */
  externalDedup?: boolean;
  /**
   * Per-step timeout in milliseconds. If the step's fn does not settle within this
   * time, the step is marked failed with a StepTimeoutError so resume can proceed
   * past it instead of being blocked forever on a hung step. 0 or undefined means
   * no timeout (a step can still hang the run).
   */
  timeoutMs?: number;
}

export interface StepContext {
  /** 1 on the first execution of this step in this run, 2 on the next, ... */
  attempt: number;
  /**
   * Pass it to APIs that deduplicate by idempotency key. Stable for this run + step + input;
   * with the `idempotencyKey` option, stable for that key in this tenant, across runs.
   */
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
  readonly #retentionDays: number | undefined;
  readonly #maxSizeBytes: number | undefined;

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
    this.#retentionDays = options.retentionDays;
    this.#maxSizeBytes = options.maxSizeBytes;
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
    // Retention / size-cap maintenance on completed runs (never the current run).
    await this.#evict().catch((e) => {
      console.error("[crukx] eviction failed:", e);
    });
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
    }
  }

  /** Retention and max-size maintenance on completed runs. Never touches the current run. */
  async #evict(): Promise<void> {
    if (this.#retentionDays === undefined && this.#maxSizeBytes === undefined)
      return;
    if (this.#retentionDays !== undefined) {
      const maxAgeMs = this.#retentionDays * 24 * 60 * 60 * 1000;
      await this.#store.purgeCompletedRunsOlderThan(maxAgeMs);
    }
    if (this.#maxSizeBytes !== undefined) {
      while (true) {
        const size = await this.#store.directorySize();
        if (size <= this.#maxSizeBytes) break;
        const evicted = await this.#store.evictOldestCompletedRun();
        if (!evicted) break;
      }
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
    const idemKey = options?.idempotencyKey;
    if (idemKey !== undefined)
      nonEmpty(`step "${name}": idempotencyKey`, idemKey);
    const externalDedup = options?.externalDedup ?? false;
    if (typeof externalDedup !== "boolean")
      throw new InvalidArgumentError(
        `step "${name}": externalDedup must be a boolean`,
      );
    const declared = options?.sideEffect ?? null;
    if (
      declared !== null &&
      declared !== "reuse-result" &&
      declared !== "execute-again"
    ) {
      throw new InvalidArgumentError(
        `step "${name}": sideEffect must be "reuse-result" or "execute-again"`,
      );
    }
    if (idemKey !== undefined && declared === "execute-again")
      throw new InvalidArgumentError(
        `step "${name}": idempotencyKey makes the effect happen once; it cannot be "execute-again"`,
      );
    // A key names an effect, so a keyed step is side-effecting.
    const sideEffect = idemKey !== undefined ? "reuse-result" : declared;
    if (externalDedup && sideEffect !== "reuse-result")
      throw new InvalidArgumentError(
        `step "${name}": externalDedup needs sideEffect "reuse-result" or an idempotencyKey`,
      );
    if (idemKey !== undefined && !this.#store.claimIdempotencyKey)
      throw new InvalidArgumentError(
        `step "${name}": this store does not support idempotencyKey`,
      );
    const inputHash = sha256(
      canonicalize({ input: options?.input, version: options?.version }),
    );

    const prev = await this.#store.getStep(key, name);
    // A fatally failed step (poison pill) is never re-executed on resume: re-throw so the
    // workflow fails fast instead of blindly repeating a doomed step.
    if (prev && prev.status === "failed" && prev.fatal) {
      throw new FatalStepError(name, prev.error ?? "unknown");
    }
    if (prev && sideEffect !== "execute-again") {
      if (prev.status === "completed" && prev.inputHash === inputHash) {
        return this.#reuse<T>(key, prev, key.runId);
      }
      if (
        prev.status === "running" &&
        sideEffect === "reuse-result" &&
        !externalDedup
      ) {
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

    if (idemKey !== undefined) {
      const claim = await this.#store.claimIdempotencyKey?.(
        key,
        owner,
        name,
        idemKey,
        inputHash,
        { takeOver: externalDedup, isOwnerDead },
      );
      switch (claim?.status) {
        case "conflict":
          throw new IdempotencyConflictError(name, idemKey);
        case "in-use":
          throw new IdempotencyKeyInUseError(name, idemKey, claim.runId);
        case "uncertain":
          throw new SideEffectUncertainError(name);
        case "completed": {
          const rec: StepRecord = {
            name,
            status: "completed",
            inputHash,
            sideEffect,
            output: claim.output,
            outputHash: claim.outputHash,
            error: null,
            attempts: 0,
            durationMs: claim.durationMs,
            usage: claim.usage,
            startedAt: claim.startedAt,
            finishedAt: claim.finishedAt,
            fatal: false,
          };
          verify(rec);
          await this.#store.copyStep(key, owner, rec);
          return this.#reuse<T>(key, rec, claim.runId);
        }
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
        canonicalize(
          idemKey !== undefined
            ? [key.tenant, "idempotencyKey", idemKey]
            : [
                key.tenant,
                key.workflow,
                key.version,
                key.runId,
                name,
                inputHash,
              ],
        ),
      ).slice(0, 32),
      reportUsage(u) {
        usage = addUsage(usage, u);
      },
    };
    const t0 = performance.now();
    let output: string;
    let ran = false;
    try {
      const value = await this.#runWithTimeout(name, options?.timeoutMs, () =>
        fn(s),
      );
      ran = true;
      output = canonicalize({ value });
    } catch (e) {
      const durationMs = Math.round(performance.now() - t0);
      const error = message(e);
      const isFatal = e instanceof FatalStepError;
      // The effect of a "reuse-result" step already happened if fn returned; its result just
      // could not be stored. Leave the step "running" so a rerun raises
      // SideEffectUncertainError instead of repeating the effect.
      if (!(ran && sideEffect === "reuse-result")) {
        await this.#store.failStep(
          key,
          owner,
          name,
          error,
          durationMs,
          usage,
          idemKey,
          isFatal,
        );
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
      idemKey,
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

  /**
   * Run `fn`, rejecting with StepTimeoutError if it does not settle within
   * `timeoutMs`. The underlying promise cannot be cancelled in JavaScript, so a
   * hung fn may keep running in the background; its result is discarded and the
   * step is marked failed so resume can proceed past it.
   */
  async #runWithTimeout<T>(
    name: string,
    timeoutMs: number | undefined,
    fn: () => Promise<T> | T,
  ): Promise<T> {
    if (!timeoutMs || timeoutMs <= 0) return fn();
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new StepTimeoutError(name, timeoutMs)),
        timeoutMs,
      );
    });
    try {
      return await Promise.race([Promise.resolve().then(fn), timeout]);
    } finally {
      if (timer) clearTimeout(timer);
    }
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
