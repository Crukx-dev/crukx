# Crukx SDK contract — v0 (frozen 2026-12-08)

Changes after the freeze need a written migration note here. Which parts may still change,
and how, is in [stability.md](stability.md).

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

## Storage

`Crukx` reads and writes state only through the `Store` interface (`packages/sdk/src/store.ts`), passed as the `store` option. Implementations:

- `SqliteStore` — the default: a local file (`node:sqlite`, Node >= 22.13). One machine.
- `PostgresStore` (`packages/sdk/src/postgres.ts`) — shared storage for serverless and multi-machine use, on any driver with `query(text, params)`: a `pg` Pool, Neon's `neon()` or Pool, postgres.js via `{ query: (t, p) => sql.unsafe(t, p) }`.
- `postgresStore(connectionString, { max?, onPoolError? })` from **`@crukxdev/sdk/pg`** — a `PostgresStore` on a `pg` Pool it creates and owns. Needs `pg` (an optional peer dependency); only this entry point loads it, so `@crukxdev/sdk` stays dependency-free and bundlers never look for `pg` otherwise. Idle connection failures go to `onPoolError` (default: logged) instead of crashing the process. `store.close()` ends the pool, once; later calls do nothing.

`PostgresStore` specifics: `migrate()` (once per deploy) creates `crukx_runs`, `crukx_steps`, `crukx_events`, `crukx_idempotency_keys` and `crukx_schema`; every write is one statement fenced on the lease; leases use the database clock; a lease is never taken over early because its owner looks dead, only when it expires; `close()` ends a client only if `postgresStore` created it.

### Multiple machines

Point every instance at the same Postgres database. Run keys are shared by every machine, so the same `runId` (within its tenant, workflow and version) on another machine resumes the same run.

- One live execution per run: a second machine gets `RunInProgressError` while the lease is live (heartbeat every 10 s, expiry after 30 s without one).
- A machine that dies mid-run keeps its lease until it expires; then any machine takes over. Completed steps are reused, interrupted ones executed again, `fatal` ones re-thrown, and an interrupted `"reuse-result"` side effect raises `SideEffectUncertainError` (or is retried under `externalDedup`). Idempotency keys are shared by all machines of the tenant.
- Proven with real processes killed mid-step against a real server (`tests/distributed.test.ts`, `tests/postgres.test.ts`; CI runs them on Postgres 17).

### Writing a store

Implement `Store` to keep state in another database (DynamoDB, an existing operational DB, ...). `tests/custom-store.test.ts` holds a complete in-memory example used end to end. A store must guarantee:

- **Leases:** `acquireRun` gives one live owner per run key (`RunInProgressError` otherwise) and creates the run if new; `renewLease` returns false once the lease is lost.
- **Fencing:** every write after `acquireRun` (`finishRun`, `startStep`, `completeStep`, `failStep`, `copyStep`, `claimIdempotencyKey`) checks that `owner` still holds the lease, atomically with the write, and throws `LeaseLostError` otherwise. An execution that was taken over can never record results.
- **Atomic steps:** `completeStep` writes status, output and output hash together; failed or interrupted steps are never recorded as completed. `startStep` clears the previous result and `fatal`, and returns the attempt number.
- **Exact values:** `output` is returned byte-identical (no JSON re-encoding): it is checked against `outputHash`, and a mismatch raises `IntegrityError`.
- **Optional methods:** `claimIdempotencyKey` (needed for `idempotencyKey` steps); `purgeCompletedRunsOlderThan` and `evictOldestCompletedRun` (needed for `retentionDays`); `usedBytes` (needed for `maxSizeBytes`); `compact`. A missing one makes the option that needs it throw `InvalidArgumentError`.

`recordEvent` and `listEvents` are telemetry: a failing `recordEvent` is logged and never fails a workflow.

## Events

`run.started`, `step.executed`, `step.reused`, `step.failed`, `run.completed`, `run.failed` — each with tenant, workflow, version, runId, timestamp; step events carry `durationMs` and `usage` (tokens, cost) where reported. `step.reused` carries the original execution's duration and usage as `avoided`.

Errors added with idempotency keys: `IdempotencyConflictError` (`IDEMPOTENCY_CONFLICT`), `IdempotencyKeyInUseError` (`IDEMPOTENCY_KEY_IN_USE`).

## Changelog

- 2026-12-19: private state files. SqliteStore (TypeScript and Python) creates a new state directory `0700` and a new state file `0600` (its `-wal` and `-shm` files follow); was `0755`/`0644` under a usual umask, readable by every local user. Existing files and directories keep their permissions. SECURITY.md documents what the state contains, deleting data, and encryption-at-rest options.
- 2026-12-19: stability promise ([stability.md](stability.md)): frozen, stable and experimental parts, and what a breaking change looks like. A state file or Postgres schema newer than the SDK now raises a `CrukxError` with code `SCHEMA_TOO_NEW` in TypeScript too (was a plain `Error`; same message).
- 2026-12-19: damaged telemetry. A stored `usage` value or event row that is not valid JSON now reads as missing (`usage: null`; the event is left out of `listEvents`) in SqliteStore, PostgresStore and the Python store, instead of throwing, so it can no longer block a resume or a report. Step outputs are unchanged: still checked against their hash (IntegrityError). No schema change.
- 2026-12-19: step renames. `StepOptions.previousNames` (Python `previous_names`): a step's old names, newest first. With no record under its name, the step uses the record under the newest old name that has one, by the usual rules (input and version must match; fatal and interrupted side effects behave as under the old name) and copies a reused result to the new name. `s.idempotencyKey` (without `idempotencyKey`) is now derived from the last listed name, the original, so it does not change on rename; steps without `previousNames` derive it as before. `step.reused` gains optional `renamedFrom`. A step executing for the first time in a run that has a completed, not-yet-called step with the same input triggers a `console.warn` (Python: `UserWarning`) suggesting `previousNames`. Additive: no schema change.
- 2026-12-19: local dashboard. CLI command `crukx dashboard [--port 4545]`: a read-only page and JSON API on 127.0.0.1 over the state file (runs, steps with time and output size, what a rerun will do, what reuse saved). Rejects requests not addressed to a local host name. No SDK API change.
- 2026-12-19: listing runs. `Store.listRuns?(tenant, filter)` (optional; SqliteStore and PostgresStore implement it) and `crukx.listRuns({ workflow?, version?, runId?, status?, limit? })` (default 50) return the tenant's runs, most recently updated first. New read-only CLI commands `crukx runs`, `crukx steps`, `crukx resume`. Additive: no schema change.
- 2026-12-19: step sizes. `step.executed` events gain `inputBytes` (UTF-8 bytes of the canonical `{ input, version }`) and `outputBytes` (bytes of the stored result), `step.failed` gains `inputBytes`, `step.reused` gains `outputBytes`; all optional in `CrukxEvent`, since events recorded earlier lack them. `getRun` steps are `StepReport` (a `StepRecord` plus `outputBytes`, null until completed). The Python client records the same fields (`output_bytes` on its `get_run` steps). SqliteStore (both languages) lists a run's steps in execution order when they started in the same millisecond (was: by name). Additive: no schema change.
- 2026-12-18: HTTP gateway. New entry point `@crukxdev/sdk/gateway` (`createGateway`, `SessionExpiredError` with code `SESSION_EXPIRED`) and CLI command `crukx serve`: durable steps over HTTP/JSON for other languages, by running this engine (protocol in docs/gateway.md, versioned under `/v1`). An abandoned session is treated as a crashed process. Additive: no schema change.
- 2026-12-18: Python client. New `crukx-python/` package (Python >= 3.11, no dependencies) with the same engine: `Crukx`, `workflow`, `step`, idempotency keys, fatal errors, `timeout_ms`, retention and pluggable storage. It shares state with the TypeScript SDK: same SQLite schema (v3), byte-identical canonical JSON (numbers formatted as JavaScript does; integers limited to ±(2^53−1)), the same input hashes, output hashes, `s.idempotency_key` values and event shapes, so a run started in one language resumes in the other (`crukx-python/tests/test_interop.py` proves it against real Node processes). Python steps time out in a worker thread that cannot be stopped; `s.cancelled` is set on timeout. Additive: no schema change.
- 2026-12-18: storage. `postgresStore(connectionString, { max?, onPoolError? })` in the new entry point `@crukxdev/sdk/pg` builds a `PostgresStore` on a `pg` Pool it owns; `pg` is an optional peer dependency. `PostgresStore` takes an optional second argument `{ onClose }`, run once by `close()`. Documented the `Store` contract for custom stores and multi-machine use on shared Postgres (see Storage). Additive: no schema change.
- 2026-12-18: per-step `timeoutMs` (0 to 2147483647; 0 or undefined: none) and `s.signal`. When fn does not settle in time, `s.signal` is aborted and the step throws `StepTimeoutError` (`STEP_TIMEOUT`), so the run fails and can be resumed instead of hanging with a live lease. fn cannot be stopped; pass `s.signal` to what it awaits (`generateTextStep` does, and takes `timeoutMs`). A timed-out step is marked failed and executes again on resume, with a fresh timeout, except a `"reuse-result"` side effect: it may still complete, so it stays `running` and keeps its idempotency key (rule 8 applies: `SideEffectUncertainError`, or re-execution with `externalDedup`). Additive: no schema change.
- 2026-12-18: explicit error taxonomy. A step that throws `FatalStepError` (`FATAL_STEP`; also any error whose `code` is `"FATAL_STEP"`) is recorded as failed with `fatal`. While its input hash (input and step version) is unchanged, resume re-throws the recorded `FatalStepError` with its original message and does not call fn; changing either executes it again. Other failures are retryable and executed again on resume, as before. `steps`/`crukx_steps` gain a `fatal` column (storage schema v3). **Migration:** SQLite state files upgrade in place on first open; on Postgres run `store.migrate()` before deploying.
- 2026-12-18: retention. `CrukxOptions.retentionDays` deletes the tenant's completed runs (with steps and events) last updated more than N days ago; `maxSizeBytes` (SqliteStore only) deletes the tenant's least recently updated completed runs while the database's used bytes exceed the cap, then compacts the file. Both run at the start of every workflow, before its lease is taken; 0 or undefined disables them; other non-positive or non-finite values throw `InvalidArgumentError`, as does `maxSizeBytes` with a store that cannot measure itself. Running and failed runs and the idempotency key ledger are never deleted. A deleted run is forgotten: rerunning its runId executes every step again, side effects included, except steps with an `idempotencyKey`. `Store` gains optional `purgeCompletedRunsOlderThan(tenant, maxAgeMs)`, `evictOldestCompletedRun(tenant)`, `usedBytes()` and `compact()`. Additive: no schema change.
- 2026-12-18: optional per-step `idempotencyKey` and `externalDedup` (see Reuse rules 9 and Idempotency keys). Storage schema v2: SQLite table `idempotency_keys`, Postgres table `crukx_idempotency_keys`. **Migration:** SQLite state files upgrade in place on first open; on Postgres run `store.migrate()` before deploying. After the upgrade, SDK versions before this one refuse the state ("newer than this SDK"), so upgrade every process sharing a database together. `crukx inspect` (read-only) still reads v1 files. `Store.completeStep` and `Store.failStep` take an optional trailing `idempotencyKey`; `Store.copyStep` now keeps the copied step's `sideEffect`, which is `null` for every forked step, so forking is unchanged. Steps without the new options behave as before.
- 2026-12-10: the package is named `@crukxdev/sdk` (was `@crukx/sdk`, never published). Migration: change the import path; behaviour and stored state are unchanged.
- 2026-12-09: added `@crukxdev/sdk/ai` with `generateTextStep`. Its step input is the model's provider and id plus all options except callbacks, `headers`, `abortSignal`, `timeout`, `maxRetries` and telemetry settings. Additive; no migration needed.
- 2026-12-09: added `PostgresStore` and the `PostgresClient` type. Additive; no migration needed.
- 2026-12-08 (Day 1 review): idempotency key now includes the input hash; failed steps record usage reported before failing (`step.failed.usage`); sparse arrays rejected; lease takeover requires matching boot id and PID namespace; `SqliteStore(path, { readOnly: true })` added; telemetry write failures are logged and never change a workflow's outcome.
