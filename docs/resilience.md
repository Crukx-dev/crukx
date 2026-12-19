# Resilience suite

Crukx's promises (completed work survives, nothing is silently repeated, damaged state is
never returned as valid) are tested by killing real processes, damaging real files and racing
real processes, against SQLite and a real Postgres server. The suite lives in
`packages/sdk/tests/resilience/` and runs:

- on every pull request, with the other tests (`pnpm test`; a few random crash sequences);
- on every release, version tag and nightly (`.github/workflows/resilience.yml`; 100 random
  crash sequences per store and mode, Node 22 and 24, Postgres 17);
- before `npm publish` of `@crukxdev/sdk` (`prepublishOnly`).

```bash
pnpm test:resilience                                   # SQLite (and in-process Postgres)
CRUKX_TEST_POSTGRES=postgres://... CRUKX_CHAOS_ITERATIONS=200 pnpm test:resilience
```

`CRUKX_TEST_POSTGRES` must point at a disposable database: the tests delete rows.

| File | Scenario | What must hold |
| --- | --- | --- |
| `mid-step-crash.test.ts` | A process SIGKILLed inside a step, after it was recorded as started and before its result committed (before or after its work, before or after a provider call, after all steps). Plus random sequences of 1–3 crashes, SQLite and Postgres. | The step is `running`, not completed; the resume executes it again (attempt 2) and reuses everything committed. Each step's work commits exactly once. A charge is never repeated: without `externalDedup` the resume raises `SideEffectUncertainError` every time; with it the retry sends the provider the same key (one charge). |
| `storage-corruption.test.ts` | A flipped byte inside a stored result in the SQLite file; a destroyed file header; a truncated file; rows with a changed output, hash or idempotency-key record; damaged usage and event rows (both stores). | Damaged results raise `IntegrityError` and are neither returned nor silently re-executed. A file that cannot be read fails to open and is not modified. A truncated file fails or resumes correctly, never with damaged data. A completed step without its output cannot be stored (schema constraint). Damaged telemetry reads as missing and never blocks a resume or a report. |
| `concurrent-resume.test.ts` | 10 processes resume the same failed run at the same moment (SQLite and Postgres); 20 simultaneous resumes in one process. | One execution at a time (`RunInProgressError` for the rest); every process ends with the same result; finished steps never run again; each remaining step executes once in total. |
| `crash.test.ts` | A process that fails or is SIGKILLed mid-workflow, restarted. | Completed steps are reused, from real process output. |
| `distributed.test.ts` | Two machines on one Postgres database; a machine killed after charging. | The run is handed over, reusing completed steps; the charge happens once. |
| `stress.test.ts` | 500 random values; awkward values and a 5 MB result on both stores; failures at random points; timeouts; parallel failures; a step longer than the 30 s lease; 10 processes racing on a fresh database (SQLite and Postgres). | Exact round-trips; every step succeeds exactly once; the lease is kept; opening and migrating a new database under contention never fails. |
| `store-parity.test.ts` | One script of scenarios on SqliteStore and PostgresStore: awkward values, resume, fatal errors and fixes, interrupted and repeated side effects, `externalDedup`, idempotency keys (reuse, conflict, in use), forks, timeouts, contention, listing, retention, tenants. | Identical results, step records (status, hashes, outputs, attempts, usage, sizes) and event sequences, and the right ones. One documented difference: steps started in the same millisecond are listed in execution order by SqliteStore, by name by PostgresStore. |

Not covered (and not claimed): power loss or a kernel crash (SQLite runs with `synchronous=FULL`
and WAL; Postgres with its own durability settings), disks that lie about flushes, and an
attacker who rewrites an output together with its hash.
