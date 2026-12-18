# Crukx SDK contract — v0 (frozen 2026-12-08)

Changes after the freeze need a written migration note here.

## API

```ts
import { Crukx } from "@crukxdev/sdk";

const crukx = new Crukx({
  dbPath?: string,          // default: $CRUKX_DB or ./.crukx/state.db; ":memory:" allowed
  tenant?: string,          // default: "default"; part of every key
  onEvent?: (e: CrukxEvent) => void,
});

const result = await crukx.workflow(
  "research-agent",
  { runId: "research-001", version?: "1", forkFrom?: "research-000" },
  async (ctx) => {
    const research = await ctx.step(
      "research",
      { input: { topic: "World models" }, version?: "1", sideEffect?: "reuse-result" | "execute-again",
        idempotencyKey?: "charge:order-1", externalDedup?: boolean },
      async (s) => {           // s: { attempt, idempotencyKey, reportUsage(u) }
        return researchAgent.run();
      },
    );
    return ctx.step("summarize", { input: research }, async () => summarize(research));
  },
);
```

## Identity

| Thing | Key |
|---|---|
| Run | `(tenant, workflow, version, runId)` — changing `version` gives a separate run, no reuse across versions |
| Step | run key + step name. A step name may appear once per execution (`DuplicateStepError`) |
| Step input hash | `sha256(canonicalJSON({ input, version }))` — sorted keys. Put model config in `input` |
| Idempotency key | `(tenant, idempotencyKey)` — shared by every run, workflow and version of the tenant |

## Reuse rules

On a rerun of the same run key, for each `ctx.step`:

1. Stored step `completed`, same input hash, output hash verifies → **reused**: fn not called, stored output returned.
2. Stored output fails its integrity hash → `IntegrityError` (never silently re-executed or returned).
3. Input hash changed → re-executed; old result replaced.
4. Stored `failed` or never started → executed.
5. Stored `running` (process died mid-step) → re-executed, **unless** the step declares a side effect with `reuse-result`, which throws `SideEffectUncertainError`: Crukx cannot know whether the effect happened.
6. `sideEffect: "execute-again"` → always executed.
7. `forkFrom` — a step missing from this run reuses the named run's completed step if the input hash matches. Side-effect steps are never forked.
8. A `"reuse-result"` step whose fn returned but whose result is not plain JSON stays `running`: its effect happened, so a rerun raises `SideEffectUncertainError` rather than repeating it.
9. `externalDedup: true` (needs `sideEffect: "reuse-result"` or `idempotencyKey`) declares that fn passes `s.idempotencyKey` to an API that deduplicates by it. Rules 5 and 8 then execute the step again, with the same `s.idempotencyKey`, instead of raising `SideEffectUncertainError`.

### Idempotency keys

A step with `idempotencyKey` is a `"reuse-result"` side effect (`"execute-again"` is refused with `InvalidArgumentError`). After rules 1 and 5, the key is claimed for the step in the tenant's key ledger, atomically and fenced on the run lease:

- Never claimed, or released → claimed; fn executes. `s.idempotencyKey` is `sha256(canonicalJSON([tenant, "idempotencyKey", key]))` truncated to 32 hex chars, the same in every run.
- Claimed with a different input hash → `IdempotencyConflictError`; fn not called.
- Completed → **reused**: the recorded output (integrity-checked) is copied into this run as a completed `"reuse-result"` step, and `step.reused.fromRunId` names the run that executed it.
- Held by an execution that still holds its run's lease → `IdempotencyKeyInUseError`.
- Held by an execution that lost its run's lease (crashed, expired, finished) without completing → `SideEffectUncertainError`, or taken over and executed when `externalDedup: true`.

Completing the step completes the key in the same write; a step whose key was taken over can no longer complete (`LeaseLostError`). If fn throws, the key is released with the failed step. If fn returned but its result could not be recorded, the key stays held (rule 8). A crash after claiming the key and before the step starts is treated as an interrupted effect: conservative, never a replay. Keys are never expired by Crukx.

A step's return value must be plain JSON (objects, arrays, strings, finite numbers, booleans, null; `undefined` object fields are dropped). Anything else (sparse arrays, Date, Map, class instance, BigInt, NaN, cycles) → `NonSerializableError`, step marked failed. The first execution returns the same JSON round-tripped value a later reuse returns.

## Guarantees and non-guarantees

- Step completion is one SQLite transaction: status, output and output hash commit together or not at all.
- One live execution per run key: a lease (`RunInProgressError` for a second caller). A lease from a dead process on the same machine and PID namespace (hostname + boot id + PID namespace) is taken over at once; otherwise it expires after 30 s without heartbeat.
- Writes are fenced on the lease owner; a process that lost its lease cannot record results (`LeaseLostError`).
- Failed or interrupted steps and runs are never recorded as completed.
- **At most once per idempotency key; exactly once only with the provider.** A step with `idempotencyKey` executes at most once per key in the tenant, except when re-executed under `externalDedup`. An effect is exactly-once only when the provider deduplicates by `s.idempotencyKey`. Without `idempotencyKey`, `s.idempotencyKey` is stable for the same run, step and input hash, and changes when the input changes.
- Tenants never share keys.

## Storage adapter

`Store` interface in `packages/sdk/src/store.ts`. Implementations: `SqliteStore` (local, `node:sqlite`, Node >= 22.13). `PostgresStore` (`packages/sdk/src/postgres.ts`; serverless and multi-machine; any driver with `query(text, params)`).

`claimIdempotencyKey` is optional on `Store`; a store without it refuses steps with `idempotencyKey` (`InvalidArgumentError`).

`PostgresStore` specifics: `migrate()` creates `crukx_runs`, `crukx_steps`, `crukx_events`, `crukx_idempotency_keys` and `crukx_schema`; every write is one statement fenced on the lease; leases use the database clock; a lease is never taken over early because its owner looks dead, only when it expires; the caller owns the driver and `close()` does not end it.

## Events

`run.started`, `step.executed`, `step.reused`, `step.failed`, `run.completed`, `run.failed` — each with tenant, workflow, version, runId, timestamp; step events carry `durationMs` and `usage` (tokens, cost) where reported. `step.reused` carries the original execution's duration and usage as `avoided`.

Errors added with idempotency keys: `IdempotencyConflictError` (`IDEMPOTENCY_CONFLICT`), `IdempotencyKeyInUseError` (`IDEMPOTENCY_KEY_IN_USE`).

## Changelog

- 2026-12-18: per-step `timeoutMs`. `StepOptions` gains an optional `timeoutMs`; a step whose fn does not settle within it is marked failed with `StepTimeoutError` so resume can proceed past a hung step instead of being blocked forever. A timed-out step is re-executable on resume (the timeout applies fresh to each attempt). Additive: no schema change, no migration needed. `StepTimeoutError` is exported from `@crukxdev/sdk`.
- 2026-12-18: explicit error taxonomy. Steps can throw `FatalStepError` to mark a failure as a poison pill that must not be retried on resume. `steps`/`crukx_steps` gains a `fatal` column (storage schema v3). **Migration:** SQLite state files upgrade in place on first open (`user_version` 2 → 3); on Postgres run `store.migrate()` before deploying. A fatally failed step is never re-executed: resume re-throws the recorded `FatalStepError` so the workflow fails fast instead of repeating a doomed step. Non-fatal failures keep the existing retry-on-resume behaviour.
- 2026-12-18: configurable retention and max-size cap. `CrukxOptions` gains optional `retentionDays` (purge completed runs older than N days) and `maxSizeBytes` (evict oldest completed runs until `.crukx/` is under the cap). Both run on every workflow start and never touch running runs. `Store` gains `purgeCompletedRunsOlderThan`, `directorySize` and `evictOldestCompletedRun`. Additive: no schema change, no migration needed; steps without the options behave as before.
- 2026-12-18: optional per-step `idempotencyKey` and `externalDedup` (see Reuse rules 9 and Idempotency keys). Storage schema v2: SQLite table `idempotency_keys`, Postgres table `crukx_idempotency_keys`. **Migration:** SQLite state files upgrade in place on first open; on Postgres run `store.migrate()` before deploying. After the upgrade, SDK versions before this one refuse the state ("newer than this SDK"), so upgrade every process sharing a database together. `crukx inspect` (read-only) still reads v1 files. `Store.completeStep` and `Store.failStep` take an optional trailing `idempotencyKey`; `Store.copyStep` now keeps the copied step's `sideEffect`, which is `null` for every forked step, so forking is unchanged. Steps without the new options behave as before.
- 2026-12-10: the package is named `@crukxdev/sdk` (was `@crukx/sdk`, never published). Migration: change the import path; behaviour and stored state are unchanged.
- 2026-12-09: added `@crukxdev/sdk/ai` with `generateTextStep`. Its step input is the model's provider and id plus all options except callbacks, `headers`, `abortSignal`, `timeout`, `maxRetries` and telemetry settings. Additive; no migration needed.
- 2026-12-09: added `PostgresStore` and the `PostgresClient` type. Additive; no migration needed.
- 2026-12-08 (Day 1 review): idempotency key now includes the input hash; failed steps record usage reported before failing (`step.failed.usage`); sparse arrays rejected; lease takeover requires matching boot id and PID namespace; `SqliteStore(path, { readOnly: true })` added; telemetry write failures are logged and never change a workflow's outcome.
