# Crukx SDK contract — v0 (frozen 2026-12-08)

Changes after the freeze need a written migration note here.

## API

```ts
import { Crukx } from "@crukxdev/sdk";

const crukx = new Crukx({
  dbPath?: string,          // default: $CRUKX_DB or ./.crukx/state.db; ":memory:" allowed
  tenant?: string,          // default: "default"; part of every key
  onEvent?: (e: CrukxEvent) => void,
  apiKey?: string,          // default: $CRUKX_API_KEY; without a key nothing is sent
});

const result = await crukx.workflow(
  "research-agent",
  { runId: "research-001", version?: "1", forkFrom?: "research-000" },
  async (ctx) => {
    const research = await ctx.step(
      "research",
      { input: { topic: "World models" }, version?: "1", sideEffect?: "reuse-result" | "execute-again" },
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

A step's return value must be plain JSON (objects, arrays, strings, finite numbers, booleans, null; `undefined` object fields are dropped). Anything else (sparse arrays, Date, Map, class instance, BigInt, NaN, cycles) → `NonSerializableError`, step marked failed. The first execution returns the same JSON round-tripped value a later reuse returns.

## Guarantees and non-guarantees

- Step completion is one SQLite transaction: status, output and output hash commit together or not at all.
- One live execution per run key: a lease (`RunInProgressError` for a second caller). A lease from a dead process on the same machine and PID namespace (hostname + boot id + PID namespace) is taken over at once; otherwise it expires after 30 s without heartbeat.
- Writes are fenced on the lease owner; a process that lost its lease cannot record results (`LeaseLostError`).
- Failed or interrupted steps and runs are never recorded as completed.
- **No exactly-once for external effects.** `s.idempotencyKey` (stable for the same run, step and input hash; changes when the input changes) is provided to pass to APIs that support idempotency keys.
- Tenants never share keys.

## Storage adapter

`Store` interface in `packages/sdk/src/store.ts`. Implementations: `SqliteStore` (local, `node:sqlite`, Node >= 22.13). `PostgresStore` (`packages/sdk/src/postgres.ts`; serverless and multi-machine; any driver with `query(text, params)`).

`PostgresStore` specifics: `migrate()` creates `crukx_runs`, `crukx_steps`, `crukx_events` and `crukx_schema`; every write is one statement fenced on the lease; leases use the database clock; a lease is never taken over early because its owner looks dead, only when it expires; the caller owns the driver and `close()` does not end it.

## Events

`run.started`, `step.executed`, `step.reused`, `step.failed`, `run.completed`, `run.failed` — each with tenant, workflow, version, runId, timestamp; step events carry `durationMs` and `usage` (tokens, cost) where reported. `step.reused` carries the original execution's duration and usage as `avoided`.

## Monitoring

With an API key, events are also sent to `https://crukx.dev/api/sdk/events` (override: `CRUKX_API_URL`) as `{ "schema": "crukx.sdk/v1", "events": [...] }`, at most 200 per request.

Sent per event: id, time, type, workflow, version, run id, step name, duration, input and output tokens, cost, model, and the error's type. Never sent: step inputs, results, error messages, tenant.

- Delivery is best effort. Undelivered events are dropped, reported once on stderr, and never change a workflow's outcome.
- `crukx.workflow()` waits for delivery before it returns, for at most a few seconds. After a failure nothing is sent for 30 s, so an outage does not slow down every run.
- A process that is killed may lose events from its last second.

## Changelog

- 2026-12-10: added `apiKey` and `CRUKX_API_KEY` for the dashboard. Additive and off without a key; no migration needed.
- 2026-12-10: the package is named `@crukxdev/sdk` (was `@crukx/sdk`, never published). Migration: change the import path; behaviour and stored state are unchanged.
- 2026-12-09: added `@crukxdev/sdk/ai` with `generateTextStep`. Its step input is the model's provider and id plus all options except callbacks, `headers`, `abortSignal`, `timeout`, `maxRetries` and telemetry settings. Additive; no migration needed.
- 2026-12-09: added `PostgresStore` and the `PostgresClient` type. Additive; no migration needed.
- 2026-12-08 (Day 1 review): idempotency key now includes the input hash; failed steps record usage reported before failing (`step.failed.usage`); sparse arrays rejected; lease takeover requires matching boot id and PID namespace; `SqliteStore(path, { readOnly: true })` added; telemetry write failures are logged and never change a workflow's outcome.
