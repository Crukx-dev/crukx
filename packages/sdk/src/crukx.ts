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
  type RunFilter,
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
   * Delete this tenant's completed runs (with their steps and events) last updated more than
   * this many days ago. Checked at the start of every workflow. Fractions are allowed.
   * 0 or undefined disables it. A deleted run is forgotten: running its runId again executes
   * every step again, side effects included, except steps with an `idempotencyKey`.
   */
  retentionDays?: number;
  /**
   * Cap on the bytes the state database holds. At the start of every workflow, while it holds
   * more, this tenant's least recently updated completed runs are deleted; then the file is
   * compacted. Running and failed runs and idempotency keys are never deleted, so the cap is
   * a target, not a guarantee. SqliteStore only. 0 or undefined disables it.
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
   * Per-step timeout in milliseconds (at most 2147483647). If fn does not settle in time,
   * `s.signal` is aborted and the step throws StepTimeoutError, so the run fails and can be
   * resumed instead of hanging. JavaScript cannot stop fn: pass `s.signal` to what it awaits.
   * The step is marked failed and executes again on resume, except a `"reuse-result"` side
   * effect: it may still complete, so it is treated as interrupted (SideEffectUncertainError
   * on resume, or re-executed with `externalDedup`) and keeps its idempotency key.
   * 0 or undefined: no timeout.
   */
  timeoutMs?: number;
  /**
   * Names this step had before, newest first, the original name last. A step's name is part of
   * its identity, so renaming it would make a resumed run execute it again (and repeat its
   * side effect). With its old names listed, a run that recorded the step under one of them
   * reuses that record (same rules as for the current name: input and version must match), and
   * `s.idempotencyKey` stays derived from the original name, so providers see the same key.
   */
  previousNames?: string[];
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
  /** Aborted when the step times out (`timeoutMs`). Pass it to fetch and SDK calls. */
  signal: AbortSignal;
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

/** A step as `getRun` reports it. */
export interface StepReport extends StepRecord {
  /** UTF-8 bytes of the stored result (`output`); null until the step completes. */
  outputBytes: number | null;
}

export interface RunReport {
  run: RunRecord;
  steps: StepReport[];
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
    this.#retentionDays = limit("retentionDays", options.retentionDays);
    this.#maxSizeBytes = limit("maxSizeBytes", options.maxSizeBytes);
    if (this.#retentionDays && !this.#store.purgeCompletedRunsOlderThan)
      throw new InvalidArgumentError(
        "retentionDays: this store cannot purge runs",
      );
    if (
      this.#maxSizeBytes &&
      !(this.#store.usedBytes && this.#store.evictOldestCompletedRun)
    )
      throw new InvalidArgumentError(
        "maxSizeBytes: this store cannot measure its size (SqliteStore can)",
      );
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

    // Before taking the lease, so compacting never delays the heartbeat. Only completed runs
    // are deleted; maintenance failures are logged and never fail the workflow.
    await this.#evict().catch((e) => {
      console.error("[crukx] retention failed:", e);
    });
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
    }
  }

  /** Retention and size-cap maintenance on this tenant's completed runs. */
  async #evict(): Promise<void> {
    const store = this.#store;
    if (this.#retentionDays)
      await store.purgeCompletedRunsOlderThan?.(
        this.#tenant,
        this.#retentionDays * 24 * 60 * 60 * 1000,
      );
    const cap = this.#maxSizeBytes;
    if (!cap || !store.usedBytes || !store.evictOldestCompletedRun) return;
    let evicted = 0;
    while (
      (await store.usedBytes()) > cap &&
      (await store.evictOldestCompletedRun(this.#tenant))
    )
      evicted++;
    if (evicted > 0) await store.compact?.();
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
    const timeoutMs = options?.timeoutMs ?? 0;
    if (
      typeof timeoutMs !== "number" ||
      !(timeoutMs >= 0 && timeoutMs <= MAX_TIMEOUT_MS)
    )
      throw new InvalidArgumentError(
        `step "${name}": timeoutMs must be between 0 and ${MAX_TIMEOUT_MS}`,
      );
    if (idemKey !== undefined && !this.#store.claimIdempotencyKey)
      throw new InvalidArgumentError(
        `step "${name}": this store does not support idempotencyKey`,
      );
    const inputJson = canonicalize({
      input: options?.input,
      version: options?.version,
    });
    const inputHash = sha256(inputJson);
    const inputBytes = byteLength(inputJson);

    const previousNames = options?.previousNames ?? [];
    if (
      !Array.isArray(previousNames) ||
      previousNames.some(
        (n) => typeof n !== "string" || n === "" || n === name,
      ) ||
      new Set(previousNames).size !== previousNames.length
    )
      throw new InvalidArgumentError(
        `step "${name}": previousNames must be distinct non-empty strings other than its name`,
      );
    // The record of this step: under its name, or else under the newest old name that has one.
    let prev = await this.#store.getStep(key, name);
    let renamedFrom: string | undefined;
    for (const old of prev ? [] : previousNames) {
      const rec = await this.#store.getStep(key, old);
      if (rec) {
        prev = { ...rec, name };
        renamedFrom = old;
        break;
      }
    }
    // A fatally failed step (poison pill) is not re-executed with the same input and version:
    // the recorded error is re-thrown. Changing either (a fix) lets it execute again.
    if (
      prev?.status === "failed" &&
      prev.fatal &&
      prev.inputHash === inputHash
    ) {
      const recorded = FatalStepError.recorded(
        renamedFrom ?? name,
        prev.error ?? "",
      );
      throw renamedFrom === undefined
        ? recorded
        : new FatalStepError(name, recorded.reason);
    }
    if (prev && sideEffect !== "execute-again") {
      if (prev.status === "completed" && prev.inputHash === inputHash) {
        if (renamedFrom !== undefined) {
          verify(prev);
          await this.#store.copyStep(key, owner, prev);
        }
        return this.#reuse<T>(key, prev, key.runId, renamedFrom);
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
      for (const from of [name, ...previousNames]) {
        const src = await this.#store.getStep(forkKey, from);
        if (!src) continue;
        if (
          src.status === "completed" &&
          src.inputHash === inputHash &&
          src.sideEffect === null
        ) {
          const rec = { ...src, name };
          verify(rec);
          await this.#store.copyStep(key, owner, rec);
          return this.#reuse<T>(
            key,
            rec,
            forkKey.runId,
            from === name ? undefined : from,
          );
        }
        break;
      }
    }
    // A keyed step is found by its key, and an "execute-again" one runs anyway: a rename
    // changes nothing for them.
    if (!prev && idemKey === undefined && sideEffect !== "execute-again")
      await this.#warnUndeclaredRename(key, seen, name, inputHash);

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
    const abort = new AbortController();
    const s: StepContext = {
      attempt,
      signal: abort.signal,
      idempotencyKey: sha256(
        canonicalize(
          idemKey !== undefined
            ? [key.tenant, "idempotencyKey", idemKey]
            : [
                key.tenant,
                key.workflow,
                key.version,
                key.runId,
                // The original name, so a renamed step keeps the key providers saw.
                previousNames.at(-1) ?? name,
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
    let timedOut = false;
    try {
      const value = await withTimeout(
        timeoutMs,
        abort,
        () => fn(s),
        () => {
          timedOut = true;
          return new StepTimeoutError(name, timeoutMs);
        },
      );
      ran = true;
      output = canonicalize({ value });
    } catch (e) {
      const durationMs = Math.round(performance.now() - t0);
      const error = message(e);
      const isFatal =
        e instanceof FatalStepError ||
        (e as { code?: unknown } | null)?.code === "FATAL_STEP";
      // The effect of a "reuse-result" step already happened if fn returned (its result just
      // could not be stored), and may still happen if it timed out (fn keeps running). Leave
      // the step "running" and its key held, so a rerun raises SideEffectUncertainError
      // instead of repeating the effect.
      if (!((ran || timedOut) && sideEffect === "reuse-result")) {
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
        inputBytes,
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
      inputBytes,
      outputBytes: byteLength(output),
      usage,
    });
    return (JSON.parse(output) as { value: T }).value;
  }

  /**
   * A step about to execute for the first time in a run that already has a completed step with
   * the same input, not called in this execution, is probably that step renamed. Say so: a
   * silent rename would repeat the work (and a side effect). Telemetry only, never an error.
   */
  async #warnUndeclaredRename(
    key: RunKey,
    seen: Set<string>,
    name: string,
    inputHash: string,
  ) {
    try {
      const orphans = (await this.#store.listSteps(key)).filter(
        (s) =>
          s.status === "completed" &&
          s.inputHash === inputHash &&
          !seen.has(s.name),
      );
      if (orphans.length === 0) return;
      const names = orphans.map((s) => JSON.stringify(s.name)).join(", ");
      console.warn(
        `[crukx] step "${name}" executes, but run "${key.runId}" has a completed step with the same input that this execution has not called: ${names}. If you renamed it, add previousNames: [${names}] to reuse its result.`,
      );
    } catch {
      // A warning must never fail the step.
    }
  }

  async #reuse<T>(
    key: RunKey,
    rec: StepRecord,
    fromRunId: string,
    renamedFrom?: string,
  ): Promise<T> {
    const output = verify(rec);
    await this.#emit({
      ...key,
      at: Date.now(),
      type: "step.reused",
      step: rec.name,
      fromRunId,
      ...(renamedFrom === undefined ? {} : { renamedFrom }),
      outputBytes: byteLength(output),
      avoided: { durationMs: rec.durationMs, usage: rec.usage },
    });
    return (JSON.parse(output) as { value: T }).value;
  }

  /**
   * This tenant's runs, most recently updated first (default: the last 50). Each filter field
   * given must match. Needs a store with `listRuns` (SqliteStore and PostgresStore have it).
   */
  async listRuns(filter: RunFilter = {}): Promise<RunRecord[]> {
    if (!this.#store.listRuns)
      throw new InvalidArgumentError("listRuns: this store cannot list runs");
    return this.#store.listRuns(this.#tenant, filter);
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
      steps: (await this.#store.listSteps(key)).map((s) => ({
        ...s,
        outputBytes: s.output === null ? null : byteLength(s.output),
      })),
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
    try {
      this.#onEvent?.(event);
    } catch (e) {
      console.error("[crukx] onEvent handler threw:", e);
    }
  }
}

function byteLength(s: string): number {
  return Buffer.byteLength(s, "utf8");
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

/** Largest delay setTimeout honours; above it Node fires the timer at once. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/**
 * Settle with fn, or reject with `onTimeout()` and abort `abort` after `ms` (0: never). fn
 * cannot be stopped; a late result or rejection is ignored.
 */
async function withTimeout<T>(
  ms: number,
  abort: AbortController,
  fn: () => Promise<T> | T,
  onTimeout: () => Error,
): Promise<T> {
  if (ms === 0) return fn();
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const e = onTimeout();
      abort.abort(e);
      reject(e);
    }, ms);
  });
  try {
    return await Promise.race([Promise.resolve().then(fn), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/** A retention option: undefined or 0 disables it; otherwise a positive finite number. */
function limit(what: string, v: unknown): number | undefined {
  if (v === undefined || v === 0) return undefined;
  if (typeof v !== "number" || !Number.isFinite(v) || v < 0)
    throw new InvalidArgumentError(
      `${what} must be a positive number, or 0 to disable`,
    );
  return v;
}

function message(e: unknown): string {
  if (e instanceof NonSerializableError || e instanceof FatalStepError)
    return e.message;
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
