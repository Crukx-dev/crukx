# crukx-python

Durable AI workflows for Python: completed steps survive crashes and are reused,
not recomputed. Mirrors the [TypeScript SDK](../packages/sdk) and uses the same
SQLite schema, so Python and Node programs can share a single state database.

## Install

Not on PyPI yet. From a checkout:

```bash
pip install -e crukx-python
```

For non-Python, non-Node stacks, see the HTTP gateway (`packages/gateway`).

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
- `retentionDays` — delete this tenant's completed runs older than N days, at the start of each
  workflow. 0 or unset: off.
- `maxSizeBytes` — while the state DB holds more, delete this tenant's oldest completed runs,
  then compact. 0 or unset: off. Running and failed runs and idempotency keys are kept.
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
- `previous_names` — the step's old names, newest first, so a renamed step reuses its record
  (and keeps its `idempotency_key`) instead of executing again. Undeclared renames warn.
- `timeout_ms` — per-step timeout (up to 2147483647). fn runs in a worker thread; after the
  timeout the step raises `StepTimeoutError` and `s.cancelled` is set, while fn keeps running
  (Python cannot stop a thread), so check `s.cancelled` in long loops. A timed-out
  `"reuse-result"` effect is never repeated silently: resume raises `SideEffectUncertainError`
  unless `external_dedup` is set.

## Step context

`fn` receives a `StepContext` with:
- `attempt` — 1, 2, ... on re-execution
- `idempotency_key` — pass it to providers that deduplicate. Stable for this run + step + input,
  or for the step's `idempotency_key` option across runs. Same value the TypeScript SDK computes.
- `cancelled` — a `threading.Event`, set when the step times out
- `report_usage(usage)` — `inputTokens`/`input_tokens`, `outputTokens`/`output_tokens` and
  `costUsd`/`cost_usd` are summed across calls; `model` and `provider` are replaced.

## Errors

Python mirrors the TS error taxonomy:
- `FatalStepError` — poison pill: resume re-raises it instead of re-running the step, until the
  step's `input` or `version` changes.
- `StepTimeoutError` — step exceeded its `timeout_ms`.
- `SideEffectUncertainError`, `IdempotencyConflictError`, `IntegrityError`, etc.

## Interoperability

`crukx-python` writes the same SQLite schema (version 3) as the TypeScript SDK's `SqliteStore`,
and computes byte-identical canonical JSON, hashes and idempotency keys. A run started in Node
can be resumed in Python, and vice versa, when both point at the same `.crukx/state.db`;
`tests/test_interop.py` proves it against real Node processes.

Step values must be plain JSON: dicts with string keys, lists, str, bool, None, finite floats,
and ints within ±(2**53−1) (what a JavaScript number holds exactly; use a string for larger IDs).
`None` is JSON `null` and is kept.

## Pluggable storage

Pass any object implementing the `Store` interface as the `store` option to swap
in DynamoDB, ClickHouse, or an existing database without forking the SDK.
