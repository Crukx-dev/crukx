# Crukx — build more, don't start over

**Developer preview.** Durable AI workflows for TypeScript and Python, and any language over
HTTP: every completed step is recorded, so
a crash, timeout or failed step never makes you pay for finished work again.

```bash
npx crukx init        # or: npm install @crukxdev/sdk
```

Requires Node ≥ 22.13. Zero runtime dependencies. Preview, but your stored state and step
identity are already frozen: see the [stability promise](docs/stability.md).

> npm has `0.1.0-preview.0`. Idempotency keys, step timeouts, fatal errors, retention,
> `@crukxdev/sdk/pg`, the Python client and the HTTP gateway are on `main` and ship in the next
> preview.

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
| `idempotencyKey` | Optional key naming a step's effect (`charge:${orderId}`). The effect runs at most once per key in the tenant, across all runs; later steps with the key get the recorded result. |
| `externalDedup` | Declare that the step passes `s.idempotencyKey` to an API that deduplicates by it; an interrupted step is then retried instead of raising `SideEffectUncertainError`. |
| `previousNames` | A step's old names, newest first (`ctx.step("summarize", { input, previousNames: ["summary"] }, fn)`). The name is part of a step's identity, so a rename alone would execute it again in a resumed run, side effect included; with its old names listed, the old record is reused and `s.idempotencyKey` stays the same. An undeclared rename is reported with `console.warn`. |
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
- Each of these is tested by killing real processes, damaging real files and racing real
  processes, on SQLite and Postgres, on every release: see the [resilience suite](docs/resilience.md).
- **Exactly-once for external effects only with the provider's help.** An interrupted
  `"reuse-result"` side effect raises `SideEffectUncertainError` instead of guessing. See
  [Side effects without duplicates](#side-effects-without-duplicates) for what closes the gap.

Full contract: [`docs/contracts.md`](docs/contracts.md).

## Side effects without duplicates

Give a step that sends an email or takes a payment an `idempotencyKey`, and pass
`s.idempotencyKey` on to the provider:

```ts
const charge = await ctx.step(
  "charge",
  {
    input: { orderId, amount },
    idempotencyKey: `charge:${orderId}`, // one key per effect in your domain
    externalDedup: true, // Stripe deduplicates by idempotency key
  },
  async (s) => {
    const pi = await stripe.paymentIntents.create(
      { amount, currency: "usd" },
      { idempotencyKey: s.idempotencyKey },
    );
    return { id: pi.id, status: pi.status }; // plain JSON
  },
);
```

- **Once per key, across runs.** Crukx records the effect under the key for the whole tenant.
  A step with the same key in any later run, workflow or version returns the recorded result
  and does not execute. This holds when no provider deduplicates.
- **The same key with a different `input`** throws `IdempotencyConflictError`. A key names
  one effect.
- **One holder at a time.** While a live execution runs the step, another one with the key
  throws `IdempotencyKeyInUseError`.
- **A failure releases the key.** If fn throws, the key is released and a later run executes
  the step.
- **A crash between the provider call and the record** is the one gap Crukx cannot close by
  itself. Without `externalDedup` the next run raises `SideEffectUncertainError`. With it,
  the step is executed again under the same `s.idempotencyKey`, and the provider turns the
  repeat into a no-op. Set it only for APIs that deduplicate.

`externalDedup` also works without `idempotencyKey`, on any `sideEffect: "reuse-result"` step.
Keys are kept as long as the state database; delete old rows of `idempotency_keys`
(`crukx_idempotency_keys` on Postgres) to forget them.

## Failures, timeouts and retention

- **Poison pills.** Throw `new FatalStepError("step", cause)` for a failure that will not go
  away on retry (bad config, missing resource). Resume re-throws it instead of calling fn
  again, until you change the step's `input` or `version`. Any other error is retried on resume.
- **Hung steps.** `{ timeoutMs: 30_000 }` fails a step that does not settle in time with
  `StepTimeoutError`, and aborts `s.signal`, so pass `s.signal` to `fetch` and SDK calls. A timed-out
  `"reuse-result"` side effect may still complete, so it is never silently repeated.
- **Retention.** `new Crukx({ retentionDays: 30, maxSizeBytes: 500_000_000 })` deletes this
  tenant's completed runs older than 30 days and, on SQLite, the oldest ones while the state
  database holds more than ~500 MB. Running and failed runs and idempotency keys are kept. A
  deleted run is forgotten: rerunning its runId executes everything again.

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

Or let Crukx make and own a `pg` pool (`npm install pg`):

```ts
import { postgresStore } from "@crukxdev/sdk/pg";

const store = await postgresStore(process.env.DATABASE_URL!, { max: 10 });
await store.migrate();
const crukx = new Crukx({ store }); // store.close() ends the pool
```

Every machine pointed at the same database shares runs: the same `runId` resumes anywhere.
An interrupted run can be resumed once its lease expires (30 s); until then a rerun throws
`RunInProgressError`. `crukx inspect` reads local SQLite state only; use `crukx.getRun()` here.

To keep state elsewhere, implement the `Store` interface; see
[Writing a store](https://github.com/Crukx-dev/crukx/blob/main/docs/contracts.md#writing-a-store).

## Other languages: Python and the HTTP gateway

**Python.** `crukx-python/` is a Python client (3.11+, no dependencies) with the same engine
and state format: a run started in Node resumes in Python, and back. Not on PyPI yet; install
it from a checkout with `pip install -e crukx-python`.

```python
from crukx import Crukx

c = Crukx()
c.workflow("report", {"runId": "report-42"}, lambda ctx: ctx.step(
    "research", {"input": {"topic": topic}}, lambda s: call_model(topic)))
```

**Go, Rust, anything else.** `npx crukx serve` runs an HTTP gateway (`@crukxdev/sdk/gateway`)
with the same durable-step semantics over JSON. It runs this engine rather than reimplementing
it, so runs move freely between HTTP, Node and Python: see [docs/gateway.md](docs/gateway.md).

## Observe

```ts
const crukx = new Crukx({ onEvent: (e) => console.log(e.type, "step" in e ? e.step : "") });
await crukx.getRun("research-agent", "research-001"); // { run, steps, events }
```

Locally, with no account or API key (these only read `.crukx/state.db`):

```bash
npx crukx runs                      # recent runs: status, steps done, time, error
npx crukx steps research-001        # each step: time, output size, tokens, cost
npx crukx resume research-001       # what a rerun reuses, repeats, or refuses
npx crukx resume research-001 -- node agent.mjs   # then rerun, with CRUKX_RUN_ID set
npx crukx dashboard                 # the same in a browser: http://localhost:4545
```

The dashboard is read-only, listens on 127.0.0.1 only, and refreshes every few seconds: runs,
each step's time and output size as bars, what a rerun will do, and what reuse saved.

`crukx resume` cannot run your code by itself: it shows the plan (e.g. a fatal step that will
be refused, or an interrupted side effect that will raise `SideEffectUncertainError`), and with
`-- <command>` runs your program with `CRUKX_RUN_ID`, `CRUKX_WORKFLOW` and `CRUKX_VERSION` set,
so it can resume the same run. Every command takes `--json`, `--tenant` and `--db`.

`step.reused` events carry `avoided: { durationMs, usage }` — the time, tokens and cost the
original execution took, i.e. what reuse saved. Only provider-reported numbers; nothing estimated.

To spot slow or bloated steps: `step.executed` events carry `durationMs`, `inputBytes` (the
canonical input the step is keyed on) and `outputBytes` (the stored result); `step.failed`
carries `durationMs` and `inputBytes`; `getRun` gives each step's `durationMs` and `outputBytes`.

## For coding agents

`npx crukx init` installs an agent skill at `.claude/skills/crukx/SKILL.md` and
`.agents/skills/crukx/SKILL.md` ([source](skills/crukx/SKILL.md)), covering when to use Crukx,
when not to, and the rules above.

## Contributing

Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md), the public
[roadmap](ROADMAP.md) and [SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## Repository

| Path | |
|---|---|
| `packages/sdk` | `@crukxdev/sdk` |
| `apps/studio` | Demo: interrupt, resume and branch a story |
| `packages/cli` | `crukx` CLI (`init`, `runs`, `steps`, `resume`, `dashboard`, `inspect`, `serve`) |
| `crukx-python` | Python client |
| `skills/crukx` | Agent skill |
| `docs/` | Contract, HTTP gateway protocol |

```bash
pnpm install && pnpm lint && pnpm typecheck && pnpm test
```

MIT licensed.
