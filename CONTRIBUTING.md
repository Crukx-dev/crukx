# Contributing

## Setup

Node ≥ 22.13 (24 recommended) and pnpm 9.

```bash
pnpm install
pnpm run ci        # lint, build, typecheck, tests with coverage gate
```

## Rules

- **Contract first.** Behaviour of `@crukxdev/sdk` is specified in
  [`docs/contracts.md`](docs/contracts.md). A change to it needs a migration note there.
- **Tests prove behaviour.** Every change to execution, persistence, reuse or concurrency comes
  with a test that fails without it. Crash behaviour is tested with real child processes, not
  mocks. Branch coverage of `packages/sdk/src` stays ≥ 90 % (enforced in CI).
- **Honest results.** Never fabricate telemetry, benchmark numbers or successful execution.
  Failed or interrupted work is never reported as completed.
- **Zero runtime dependencies** in `@crukxdev/sdk` unless there is no reasonable alternative.
- **Small commits** with a conventional prefix (`feat(sdk):`, `fix(cli):`, `docs:`, `ci:`)
  and the tracking issue key, e.g. `(SHA-29)`.

## Pull requests

CI must be green: lint, build, typecheck, tests, dependency audit, packed-tarball install
smoke test, and secret scan. Describe what changed, how it was verified, and known limitations.
