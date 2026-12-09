# Crukx — build more, don't start over

**Developer preview.** Durable AI workflows for TypeScript: every completed step is recorded, so
a crash, timeout or failed step never makes you pay for finished work again.

```bash
npx crukx init        # or: npm install @crukxdev/sdk
```

Requires Node ≥ 22.13. Zero runtime dependencies.

## 60-second example

```ts
import { Crukx } from "@crukxdev/sdk";

const crukx = new Crukx(); // state in ./.crukx/state.db

const summary = await crukx.workflow(
  "research-agent",
  { runId: "research-001" },
  async (ctx) => {
    const research = await ctx.step(
      "research",
      { input: { topic: "World models", model: "gpt-x" } },
      async (s) => {
        const r = await researchAgent.run("World models");
        s.reportUsage({ inputTokens: r.usage.input, outputTokens: r.usage.output });
        return r.text;
      },
    );
    return ctx.step("summarize", { input: { research } }, async () => summarize(research));
  },
);
```

If `summarize` fails (or the process dies), run the same code again with the same `runId`:
`research` is **reused** from the recorded result, only `summarize` executes.

```text
Workflow started
Step research: reused
Step summarize: completed
Workflow completed
```

The same reuse sequence is asserted, from real process output, by a test (`packages/sdk/tests/crash.test.ts`) that kills a
child process mid-workflow and restarts it.

## Concepts

| | |
|---|---|
| `runId` | Identity of one execution. Same `runId` → resume. Derive it from your domain (request/document id). |
| `ctx.step(name, { input }, fn)` | A recorded unit of work. `input` = everything the result depends on; change it and the step re-executes. Names are unique per run. |
| `version` | On a step or workflow. Bump it when code changes so old results are not reused. |
| `sideEffect` | `"reuse-result"` (do once) or `"execute-again"` (every run). Required for steps that touch the outside world. |
| `forkFrom` | Start a new run that reuses matching completed steps of another run — branching without recomputing. |
| `tenant` | Isolation boundary; part of every key. |

Step results must be plain JSON. The first execution returns the same JSON value a later reuse
returns, so behaviour does not change between fresh and resumed runs.

## Guarantees — and what is not guaranteed

- A step is recorded as completed atomically with its output and an integrity hash; tampered or
  corrupted results raise `IntegrityError`, never return silently.
- One execution per run at a time (`RunInProgressError`); a crashed process's claim is taken over
  at once on the same machine (SQLite), or after 30 s elsewhere and on Postgres. A process that lost its claim cannot write.
- Failed or interrupted work is never reported as completed.
- **Not exactly-once for external effects.** An interrupted `"reuse-result"` side effect raises
  `SideEffectUncertainError` instead of guessing; `s.idempotencyKey` is provided for APIs that
  deduplicate.

Full contract: [`docs/contracts.md`](https://github.com/Crukx-dev/crukx/blob/main/docs/contracts.md).

## With the AI SDK

```ts
import { generateText } from "ai";
import { generateTextStep } from "@crukxdev/sdk/ai";

const { text } = await generateTextStep(ctx, "research", generateText, { model, prompt });
```

The model id and every option that affects the result become the step's input, and reported token
usage is recorded. Returns `{ text, finishReason, usage }`. Calls with tools or structured `output`
are refused before the model runs: wrap those in `ctx.step` with an explicit `input`.

## Serverless and multiple machines: Postgres

Local state is a SQLite file. On Vercel or across machines, use Postgres (Neon, Supabase, RDS...).
Bring your own driver; the SDK adds none:

```ts
import { neon } from "@neondatabase/serverless";
import { Crukx, PostgresStore } from "@crukxdev/sdk";

const store = new PostgresStore(neon(process.env.DATABASE_URL!)); // or a `pg` Pool
await store.migrate(); // once per deploy; creates crukx_* tables if missing
const crukx = new Crukx({ store });
```

An interrupted run can be resumed once its lease expires (30 s); until then a rerun throws
`RunInProgressError`. `crukx inspect` reads local SQLite state only; use `crukx.getRun()` here.

## Observe

```ts
const crukx = new Crukx({ onEvent: (e) => console.log(e.type, "step" in e ? e.step : "") });
await crukx.getRun("research-agent", "research-001"); // { run, steps, events }
```

```bash
npx crukx inspect research-agent research-001
```

`step.reused` events carry `avoided: { durationMs, usage }` — the time, tokens and cost the
original execution took, i.e. what reuse saved. Only provider-reported numbers; nothing estimated.

### Dashboard

Create an API key at [crukx.dev/app/sdk](https://crukx.dev/app/sdk) and set `CRUKX_API_KEY` where your
code runs. Your runs, failures and savings then show up there. Without a key nothing is sent. With
one, the SDK sends names, timings, token counts and costs, never step inputs, results or error
messages. [What is sent](https://crukx.dev/docs#monitor)

## For coding agents

`npx crukx init` installs an agent skill at `.claude/skills/crukx/SKILL.md` and
`.agents/skills/crukx/SKILL.md` ([source](https://github.com/Crukx-dev/crukx/blob/main/skills/crukx/SKILL.md)), covering when to use Crukx,
when not to, and the rules above.

## Repository

| Path | |
|---|---|
| `packages/sdk` | `@crukxdev/sdk` |
| `packages/cli` | `crukx` CLI (`init`, `inspect`) |
| `skills/crukx` | Agent skill |
| `docs/` | Contract, audit notes |

```bash
pnpm install && pnpm lint && pnpm typecheck && pnpm test
```

MIT licensed.
