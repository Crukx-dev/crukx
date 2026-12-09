# Crukx — engineering rules for coding agents

Contract: `docs/contracts.md` (frozen; changes need a migration note there).
Contributor rules: `CONTRIBUTING.md`.

- Reference the tracking issue key in commit messages, e.g. `feat(sdk): ... (SHA-29)`.
- `pnpm run ci` (lint, build, typecheck, tests with coverage gate) passes before every commit.
- Tests prove behaviour with real execution (child processes for crash tests). Never fabricate
  telemetry, benchmarks or successful execution.
- Never silently replay side effects; never report failed or interrupted work as successful.
- `@crukxdev/sdk` keeps zero runtime dependencies.
