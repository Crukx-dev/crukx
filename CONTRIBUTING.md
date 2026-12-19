# Contributing

Thanks for helping. Crukx is small enough that one good pull request matters, and its users
trust it with work they do not want to pay for twice, so the bar is: **every change is tested
by real execution, and nothing claims more than it does.**

## Setup

Node ≥ 22.13 (24 recommended), pnpm 9. Python ≥ 3.11 for `crukx-python/`.

```bash
pnpm install
pnpm run ci                    # lint, build, typecheck, tests with coverage gate
pnpm test:resilience           # crash, corruption, contention and store-parity suite

# against a real Postgres (a disposable database: tests delete rows)
CRUKX_TEST_POSTGRES=postgres://postgres:test@127.0.0.1:5432/postgres pnpm run ci

cd crukx-python && python -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/ruff check src tests && .venv/bin/mypy src && .venv/bin/pytest -q
```

| Path | What |
| --- | --- |
| `packages/sdk` | `@crukxdev/sdk`: engine (`src/crukx.ts`), stores (`store.ts`, `postgres.ts`), HTTP gateway |
| `packages/cli` | `crukx` CLI: `init`, `runs`, `steps`, `resume`, `dashboard`, `inspect`, `serve` |
| `crukx-python` | Python client, same engine and state format |
| `apps/studio` | Demo app |
| `docs/` | Contract, stability promise, resilience suite, gateway protocol, security notes |

## Rules

- **Contract first.** Behaviour of `@crukxdev/sdk` is specified in
  [`docs/contracts.md`](docs/contracts.md). A change to it needs a changelog entry there, and a
  breaking change follows [`docs/stability.md`](docs/stability.md).
- **Tests prove behaviour.** Every change to execution, persistence, reuse or concurrency comes
  with a test that fails without it. Crash behaviour is tested with real child processes, not
  mocks. Branch coverage of `packages/sdk/src` stays ≥ 90 % (enforced in CI). Durability or
  concurrency changes add a case to the [resilience suite](docs/resilience.md).
- **Both languages.** A change to the engine's behaviour or the state format lands in the
  TypeScript SDK and `crukx-python/` together, with an interop test when they share data.
- **Honest results.** Never fabricate telemetry, benchmark numbers or successful execution.
  Failed or interrupted work is never reported as completed.
- **Zero runtime dependencies** in `@crukxdev/sdk` and `crukx-python` unless there is no
  reasonable alternative.
- **Small commits** with a conventional prefix (`feat(sdk):`, `fix(cli):`, `docs:`, `ci:`)
  and the tracking issue key, e.g. `(SHA-29)`.

## Pull requests

1. Open an issue first for anything bigger than a bug fix, so we can agree on the approach.
2. CI must be green: lint, build, typecheck, tests (Node 22 and 24, Postgres 17), Python
   (3.11 and 3.13), dependency audit, packed-tarball install smoke test, and secret scan.
3. Describe what changed, how it was verified, and known limitations (the template asks).
4. A [code owner](.github/CODEOWNERS) reviews. Maintainers' own changes are reviewed by the
   other maintainer, not merged on their own judgement alone.

Good first contributions: a gateway client in Go or Rust (`docs/gateway.md`), examples for
common pipelines, and anything labelled `good first issue`.

## Releases

A release is cut from `main` by a maintainer:

1. `pnpm run ci` and the resilience suite with real Postgres (`resilience.yml` runs it on the
   tag with 100 random crash sequences; `npm publish` runs it again via `prepublishOnly`).
2. Bump versions; move the `docs/contracts.md` changelog entries under the version.
3. Tag `sdk-vX.Y.Z`, publish `@crukxdev/sdk` and `crukx` to npm with 2FA, and a GitHub release.

**Bus factor.** Publishing must never depend on one person: the npm packages need at least two
owners with 2FA, and the GitHub organization at least two admins. Today `@crukxdev/sdk` and
`crukx` have one npm owner; adding a second is on the [roadmap](ROADMAP.md).

## Becoming a maintainer

Contributors with several merged, reviewed pull requests who know an area well are invited to
become code owners for it, then maintainers (merge rights, release rights, npm ownership).
Maintainers who step away hand over their areas and keys; access is reviewed every quarter.
