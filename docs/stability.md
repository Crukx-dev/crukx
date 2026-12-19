# Stability promise

Crukx is a developer preview (`0.1.0-preview.N`). That is honest: the API can still change.
But a library that stores your finished work must not lose it on upgrade, so some things are
already frozen. This page says which, and what a breaking change looks like when one happens.

## Three levels

### Frozen: will not change incompatibly, preview or not

Breaking these would make an upgraded program redo finished work, repeat side effects, or
lose state. They change only to fix a security problem, and then with a migration.

- **State you already have.** Every SDK version reads state written by older versions; schema
  migrations are automatic, forward-only and never delete data. An SDK refuses state written
  by a newer one (error code `SCHEMA_TOO_NEW`) instead of guessing. Applies to the SQLite file
  (`.crukx/state.db`), the Postgres `crukx_*` tables, and the Python client, which shares them.
- **Step identity and reuse.** What makes a step reused: tenant, workflow, workflow version,
  run id, step name (or one of its `previousNames`), and the canonical hash of its `input` and
  `version`. Canonical JSON, the hashes and `s.idempotencyKey` derivation are frozen, in both
  languages: an upgrade never turns a reused step into a re-executed one.
- **Side-effect safety.** An interrupted `"reuse-result"` step is never silently re-executed;
  a stored output is never returned unless its hash matches.
- **Error codes**: `RUN_IN_PROGRESS`, `LEASE_LOST`, `SIDE_EFFECT_UNCERTAIN`, `INTEGRITY`,
  `NON_SERIALIZABLE`, `DUPLICATE_STEP`, `INVALID_ARGUMENT`, `IDEMPOTENCY_CONFLICT`,
  `IDEMPOTENCY_KEY_IN_USE`, `FATAL_STEP`, `STEP_TIMEOUT`, `SCHEMA_TOO_NEW`. Codes are not
  renamed or reused for other meanings; messages may change. Branch on `error.code`.
- **The core API**: `new Crukx({ dbPath, store, tenant, onEvent })`, `crukx.workflow(name,
  { runId, version, forkFrom }, fn)`, `ctx.step(name, { input, version, sideEffect,
  idempotencyKey, externalDedup }, fn)`, the step context (`attempt`, `idempotencyKey`,
  `reportUsage`, `signal`), `crukx.getRun()`, `crukx.close()`.

### Stable: changes only with a deprecation first

Expected to stay; if one must change before 1.0, the old form keeps working, with a
deprecation warning, for at least one preview release.

- Options: `timeoutMs`, `retentionDays`, `maxSizeBytes`, `previousNames`; `FatalStepError`.
- `crukx.listRuns()`, `SqliteStore`, `PostgresStore`, `postgresStore` (`@crukxdev/sdk/pg`),
  `generateTextStep` (`@crukxdev/sdk/ai`).
- The `Store` interface for custom stores. New methods are added as optional.
- Event shapes (`CrukxEvent`), `RunReport` and `StepReport`: fields are only added.
- CLI commands and flags, and their `--json` output. Human-readable output may change.

### Experimental: may change in any preview

- The Python client's API (`crukx-python`). Its state format is frozen with the rest.
- The HTTP gateway (`@crukxdev/sdk/gateway`, `crukx serve`). Its protocol is versioned under
  `/v1`; until 1.0, `/v1` itself may still change.
- `crukx dashboard`'s page and JSON API, and `crukx resume`'s environment variables.

## What a breaking change looks like

1. It is listed in the [`docs/contracts.md` changelog](contracts.md#changelog), marked
   **Breaking**, with the reason and the exact migration.
2. Unless it is a security fix, the old behaviour first ships deprecated, with a one-time
   warning naming the replacement, for at least one preview release.
3. State is migrated automatically on open, and a test upgrades a real old state file.
4. The resilience suite (docs/resilience.md) passes on the release.
5. During `0.x`, a breaking change bumps the minor version (`0.1` → `0.2`); after 1.0 it
   bumps the major, per [semver](https://semver.org).

## When 1.0

There is no date. 1.0 ships when all of these hold:

- the preview has had real users for at least three months without a change to the state
  format;
- nothing in the Stable list has needed a breaking change for a release;
- the resilience suite has run on every release since the next preview;
- at least two maintainers can review and publish (CONTRIBUTING.md, "Bus factor").

At 1.0, Frozen and Stable merge into the 1.x API. After 1.0, the previous major version gets
security fixes for six months after the next major ships.
