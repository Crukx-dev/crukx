# Crukx SDK contract — v0 (frozen 2026-12-08)

Changes after the freeze need a written migration note here.

## API

```ts
import { Crukx } from "@crukxdev/sdk";

const crukx = new Crukx({
  dbPath?: string,          // default: $CRUKX_DB or ./.crukx/state.db; ":memory:" allowed
  tenant?: string,          // default: "default"; part of every key
  onEvent?: (e: CrukxEvent) => void,
  retentionDays?: number,   // delete completed runs older than this; 0/undefined: off
  maxSizeBytes?: number,    // SqliteStore: evict oldest completed runs above this; 0/undefined: off
});

const result = await crukx.workflow(
  "research-agent",
  { runId: "research-001", version?: "1", forkFrom?: "research-000" },
  async (ctx) => {
    const research = await ctx.step(
      "research",
      { input: { topic: "World models" }, version?: "1", sideEffect?: "reuse-result" | "execute-again",
        idempotencyKey?: "charge:order-1", externalDedup?: boolean, timeoutMs?: 30_000 },
      async (s) => {           // s: { attempt, idempotencyKey, signal, reportUsage(u) }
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
6a. Stored `failed` with `fatal` (fn threw `FatalStepError`) and the same input hash → the recorded `FatalStepError` is re-thrown; fn not called. Checked before rules 1–6.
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

### Postgres from a connection string

`postgresStore(connectionString, { max? })` (`packages/sdk/src/postgres.ts`, also exported from `@crukxdev/sdk`) builds a `PostgresStore` backed by a `pg` connection pool from a Postgres connection string. `pg` is loaded lazily, so the rest of `@crukxdev/sdk` stays dependency-free. Run `store.migrate()` once per deploy, and call `store.close()` to end the pool:

```ts
import { Crukx } from "@crukxdev/sdk";
import { postgresStore } from "@crukxdev/sdk";

const store = await postgresStore(
  "postgres://postgres:test@localhost:5432/crukx",
  { max: 10 },
);
await store.migrate();
const crukx = new Crukx({ store, tenant: "acme" });
```

Because Postgres is shared storage, it is what you use for multi-machine and serverless deployments: many `Crukx` instances on different machines point at the same database, lease runs, and resume each other's work. Postgres cannot measure its own stored size, so `maxSizeBytes` is a `SqliteStore`-only option; `retentionDays` works with any store that implements `purgeCompletedRunsOlderThan`.
## Pluggable storage

`Store` is the public storage boundary. `Crukx` depends only on the `Store` interface — never on `SqliteStore` or `PostgresStore` internals — so teams can swap in DynamoDB, ClickHouse, an existing operational DB, or any other backend by implementing `Store` and passing it as the `store` option:

```ts
const crukx = new Crukx({ store: myDynamoDBStore, tenant: "acme" });
```

### Store contract

Every method is fenced on the run lease `owner`: a write that does not match the current lease holder throws `LeaseLostError`, so an execution that lost its lease can never record results.

Required methods:

- `acquireRun(key, owner, ttlMs, isOwnerDead)` — take the run's lease, creating the run if new; throw `RunInProgressError` if a live owner holds it.
- `renewLease(key, owner, ttlMs)` — extend the lease; `false` if the lease was already lost.
- `finishRun(key, owner, status, error?)` — mark the run completed or failed and release the lease.
- `getRun(key)`, `getStep(key, name)`, `listSteps(key)` — reads.
- `startStep(key, owner, name, inputHash, sideEffect)` — mark a step running; returns the attempt number.
- `completeStep(key, owner, name, output, outputHash, durationMs, usage, idempotencyKey?)` — atomically record a completed step.
- `failStep(key, owner, name, error, durationMs, usage, idempotencyKey?, fatal?)` — record a failed step; `fatal` marks a poison-pill step that resume must not re-execute.
- `copyStep(key, owner, step)` — copy a completed step into this run (forkFrom).
- `recordEvent(event)`, `listEvents(key)` — telemetry.
- `close()` — release resources.

Optional methods (only implement what you need):

- `claimIdempotencyKey(...)` — required only if steps use `idempotencyKey`; otherwise Crukx refuses those steps with `InvalidArgumentError`.
- `purgeCompletedRunsOlderThan(tenant, maxAgeMs)`, `evictOldestCompletedRun(tenant)`, `usedBytes()`, `compact()` — required only if `retentionDays` or `maxSizeBytes` are used.

The step contract: a completed step's `output` and `outputHash` must match (`sha256(output) === outputHash`); `IntegrityError` otherwise. Failed or interrupted steps are never recorded as completed.

### What a custom store must guarantee

- One live execution per run key (lease).
- Writes atomic per step: status, output and hash commit together.
- A step's result is returned byte-identical on first execution and on reuse.
- Never silently replay a side effect or report failed work as successful.
## Distributed runs

`.crukx/` is local to one machine. For serverless and multi-machine deployments, state must live in shared storage so any instance can lease and resume any run. `PostgresStore` is that shared storage: point every `Crukx` instance at the same Postgres database, run `store.migrate()` once per deploy, and give each run a globally unique `runId`.

- **One live execution per run:** a lease (`acquireRun`) serializes execution; a second instance gets `RunInProgressError` while a lease is live.
- **Crash recovery:** if an instance dies mid-step, its step stays `running` and its lease expires; another instance takes over the lease and resumes. A `"reuse-result"` step left `running` throws `SideEffectUncertainError` (never silently replayed); use `sideEffect: "execute-again"` or `externalDedup` to explicitly re-run.
- **Resume:** completed steps are reused, failed/interrupted steps re-execute (except poison-pill steps marked `fatal`), so a handoff between machines never redoes finished work.

```ts
import { Crukx } from "@crukxdev/sdk";
import { PostgresStore } from "@crukxdev/sdk";
import { Pool } from "pg";

const store = new PostgresStore(new Pool({ connectionString }));
await store.migrate(); // once per deploy
const crukx = new Crukx({ store, tenant: "acme" });
```

`pg` is a peer dependency you install yourself; the core SDK stays dependency-free.

## Events

`run.started`, `step.executed`, `step.reused`, `step.failed`, `run.completed`, `run.failed` — each with tenant, workflow, version, runId, timestamp; step events carry `durationMs` and `usage` (tokens, cost) where reported. `step.reused` carries the original execution's duration and usage as `avoided`.

Errors added with idempotency keys: `IdempotencyConflictError` (`IDEMPOTENCY_CONFLICT`), `IdempotencyKeyInUseError` (`IDEMPOTENCY_KEY_IN_USE`).

## Changelog

- 2026-12-18: pluggable storage. `Store` is documented as the public storage boundary; `Crukx` depends only on it, so teams can swap in DynamoDB, ClickHouse, or an existing DB by implementing `Store`. `tests/custom-store.test.ts` proves a custom in-memory store plugs into `Crukx` end to end (run, resume, step reuse, failure). Additive: no API or schema change.
- 2026-12-18: documented Postgres adapter. `postgresStore(connectionString, { max? })` builds a `PostgresStore` backed by a `pg` connection pool from a Postgres connection string (`pg` loaded lazily; the core SDK stays dependency-free). Run `store.migrate()` once per deploy; `store.close()` ends the pool. `PostgresStore` keeps its existing behavior: schema migrations, lease-fenced single-statement writes, database-clock leases. Additive: no schema change.
- 2026-12-18: distributed / multi-machine runs. Documented `PostgresStore` as shared storage for serverless and multi-machine deployments: every `Crukx` instance points at the same Postgres database, leases serialize execution, an expired lease lets another instance take over and resume, and completed steps are reused across machines. `tests/distributed.test.ts` proves two simulated machines share one database (resume reuses completed steps; a second live machine is refused). Additive: no API or schema change.
- 2026-12-18: per-step `timeoutMs` (0 to 2147483647; 0 or undefined: none) and `s.signal`. When fn does not settle in time, `s.signal` is aborted and the step throws `StepTimeoutError` (`STEP_TIMEOUT`), so the run fails and can be resumed instead of hanging with a live lease. fn cannot be stopped; pass `s.signal` to what it awaits (`generateTextStep` does, and takes `timeoutMs`). A timed-out step is marked failed and executes again on resume, with a fresh timeout, except a `"reuse-result"` side effect: it may still complete, so it stays `running` and keeps its idempotency key (rule 8 applies: `SideEffectUncertainError`, or re-execution with `externalDedup`). Additive: no schema change.
- 2026-12-18: explicit error taxonomy. A step that throws `FatalStepError` (`FATAL_STEP`; also any error whose `code` is `"FATAL_STEP"`) is recorded as failed with `fatal`. While its input hash (input and step version) is unchanged, resume re-throws the recorded `FatalStepError` with its original message and does not call fn; changing either executes it again. Other failures are retryable and executed again on resume, as before. `steps`/`crukx_steps` gain a `fatal` column (storage schema v3). **Migration:** SQLite state files upgrade in place on first open; on Postgres run `store.migrate()` before deploying.
- 2026-12-18: retention. `CrukxOptions.retentionDays` deletes the tenant's completed runs (with steps and events) last updated more than N days ago; `maxSizeBytes` (SqliteStore only) deletes the tenant's least recently updated completed runs while the database's used bytes exceed the cap, then compacts the file. Both run at the start of every workflow, before its lease is taken; 0 or undefined disables them; other non-positive or non-finite values throw `InvalidArgumentError`, as does `maxSizeBytes` with a store that cannot measure itself. Running and failed runs and the idempotency key ledger are never deleted. A deleted run is forgotten: rerunning its runId executes every step again, side effects included, except steps with an `idempotencyKey`. `Store` gains optional `purgeCompletedRunsOlderThan(tenant, maxAgeMs)`, `evictOldestCompletedRun(tenant)`, `usedBytes()` and `compact()`. Additive: no schema change.
- 2026-12-18: optional per-step `idempotencyKey` and `externalDedup` (see Reuse rules 9 and Idempotency keys). Storage schema v2: SQLite table `idempotency_keys`, Postgres table `crukx_idempotency_keys`. **Migration:** SQLite state files upgrade in place on first open; on Postgres run `store.migrate()` before deploying. After the upgrade, SDK versions before this one refuse the state ("newer than this SDK"), so upgrade every process sharing a database together. `crukx inspect` (read-only) still reads v1 files. `Store.completeStep` and `Store.failStep` take an optional trailing `idempotencyKey`; `Store.copyStep` now keeps the copied step's `sideEffect`, which is `null` for every forked step, so forking is unchanged. Steps without the new options behave as before.
- 2026-12-10: the package is named `@crukxdev/sdk` (was `@crukx/sdk`, never published). Migration: change the import path; behaviour and stored state are unchanged.
- 2026-12-09: added `@crukxdev/sdk/ai` with `generateTextStep`. Its step input is the model's provider and id plus all options except callbacks, `headers`, `abortSignal`, `timeout`, `maxRetries` and telemetry settings. Additive; no migration needed.
- 2026-12-09: added `PostgresStore` and the `PostgresClient` type. Additive; no migration needed.
- 2026-12-08 (Day 1 review): idempotency key now includes the input hash; failed steps record usage reported before failing (`step.failed.usage`); sparse arrays rejected; lease takeover requires matching boot id and PID namespace; `SqliteStore(path, { readOnly: true })` added; telemetry write failures are logged and never change a workflow's outcome.
