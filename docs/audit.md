# Reuse audit — 2026-12-08

| Asset | Where | Verdict |
|---|---|---|
| Durable workflow / step reuse engine | — | **Did not exist.** Built new in `packages/sdk`. |
| `@crukx/eval-sdk` (eval HTTP client) | `Crukx` repo HEAD `crukx/packages/sdk` | Drop: different product (eval gate). |
| TS release-gate CLI (`crukx/packages/cli`) | `Crukx` repo HEAD | Drop: superseded by `crukx-rs`; unrelated to workflows. |
| `crukx-mcp` (v0.1.26, published) | `Crukx` repo HEAD | P1: reuse server/bin scaffolding for MCP tools if time allows. |
| `crukx-api` (Fastify 5, Clerk, Neon Postgres, namespace-scoped tokens, Vercel) | `Crukx-dev/crukx-api` | **Reuse** for Day 2 hosted storage + auth: tenant = namespace. |
| `crukx-rs`, `crukx-crx`, `crukx-sync`, CUDA decoder | separate repos | Keep independent; adapters later (P2). |

Decisions:
- New monorepo `crukx-platform`; existing `Crukx` repo untouched (branch `gpu-decoder` has 769 staged deletions pending its own decision).
- Local store on `node:sqlite` → zero runtime dependencies, no native build at install. Requires Node ≥ 22.13 (Node 22 prints an ExperimentalWarning; Node 24 does not).
- No Zod in the SDK runtime: inputs are validated by hand at the API boundary to keep zero deps.
