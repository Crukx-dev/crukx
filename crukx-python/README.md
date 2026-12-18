# crukx-python

Durable AI workflows for Python: completed steps survive crashes and are reused,
not recomputed. Mirrors the [TypeScript SDK](../packages/sdk) and uses the same
SQLite schema, so Python and Node programs can share a single state database.

## Install

```bash
pip install -e .
```

## Quick start

```python
from crukx import Crukx

c = Crukx({"dbPath": ".crukx/state.db"})

result = c.workflow(
    "research-agent",
    {"runId": "research-001"},
    lambda ctx: ctx.step(
        "research",
        {"input": {"topic": "World models"}},
        lambda s: {"summary": "..."},
    ),
)
```

## API

### `Crukx(options)`

- `dbPath` — SQLite file. Default: `$CRUKX_DB` or `.crukx/state.db`. Use `":memory:"` for tests.
- `tenant` — isolation boundary. Default `"default"`.
- `retentionDays` — purge completed runs older than N days at the start of each workflow.
- `maxSizeBytes` — cap on state DB size; evicts oldest completed runs until under the cap.
- `store` — inject a custom `Store` implementation (DynamoDB, ClickHouse, etc.).
- `onEvent` — called for every run/step event.

### `workflow(name, options, fn)`

```python
c.workflow("wf", {"runId": "r1", "version": "1"}, lambda ctx: ctx.step("a", {}, lambda s: 1))
```

- `runId` — rerunning with the same `runId` resumes the run.
- `version` — bump when logic changes; different versions never share results.
- `forkFrom` — reuse completed steps from another run.

### `step(name, options, fn)` (via the `WorkflowContext` passed to `fn`)

- `input` — everything the result depends on; changing it re-executes the step.
- `version` — bump when the step's code changes.
- `side_effect` — `"reuse-result"` (never re-run once done) or `"execute-again"` (always run).
- `idempotency_key` — names a cross-run effect; deduplicates by it.
- `external_dedup` — the step passes its key to an API that deduplicates (Stripe, email).
- `timeout_ms` — per-step timeout; a hung step is marked failed so resume can proceed.

## Step context

`fn` receives a `StepContext` with:
- `attempt` — 1, 2, ... on re-execution
- `idempotency_key` — stable key for this run + step + input
- `report_usage(usage)` — report provider usage (tokens, cost)

## Errors

Python mirrors the TS error taxonomy:
- `FatalStepError` — poison pill; resume will not re-execute the step.
- `StepTimeoutError` — step exceeded its `timeout_ms`.
- `SideEffectUncertainError`, `IdempotencyConflictError`, `IntegrityError`, etc.

## Interoperability

`crukx-python` writes the same SQLite schema (version 3) as the TypeScript SDK's
`SqliteStore`. A run started in Node can be resumed in Python, and vice versa,
as long as both point at the same `.crukx/state.db`.

## Pluggable storage

Pass any object implementing the `Store` interface as the `store` option to swap
in DynamoDB, ClickHouse, or an existing database without forking the SDK.
