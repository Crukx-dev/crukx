---
name: crukx
description: Make multi-step AI workflows resumable so completed LLM/agent steps are reused instead of recomputed after a crash, failure, timeout or rerun. Use when building TypeScript/Node apps with chains of expensive model calls, agents, or pipelines where losing finished work costs money or time. Not for single model calls, pure functions, or browser-only code.
---

# Crukx — don't lose completed AI work

`@crukxdev/sdk` records each completed step of a workflow. Rerunning the workflow with the same
`runId` returns stored results for completed steps and executes only what is missing, failed
or changed.

## When to use

- Two or more expensive steps (LLM calls, agent runs, embeddings, tool chains) in sequence.
- A later step can fail (timeouts, rate limits, deploys, crashes) and redoing earlier steps wastes money.
- You want branches ("alternative ending") that reuse a shared prefix of work.

## When NOT to use

- A single model call, or cheap/deterministic code: plain code is simpler.
- Browser/edge runtimes: needs Node >= 22.13 (`node:sqlite`).
- Exactly-once delivery of external effects: Crukx does not provide it (see side effects below).

## Install

```bash
npx crukx init          # installs @crukxdev/sdk, ignores .crukx/, adds this skill
# or
npm install @crukxdev/sdk
```

## API

```ts
import { Crukx } from "@crukxdev/sdk";

const crukx = new Crukx();          // state in ./.crukx/state.db (override: dbPath or CRUKX_DB)

const summary = await crukx.workflow(
  "research-agent",
  { runId: `research-${topicId}` },  // same runId = resume
  async (ctx) => {
    const notes = await ctx.step(
      "research",
      { input: { topic, model: "gpt-x", temperature: 0 } },  // everything the result depends on
      async (s) => {
        const r = await generateText({ model, prompt });
        s.reportUsage({ inputTokens: r.usage.inputTokens, outputTokens: r.usage.outputTokens });
        return r.text;
      },
    );
    return ctx.step("summarize", { input: { notes } }, async () => summarize(notes));
  },
);
```

With the AI SDK, plain `generateText` calls need no manual input or usage:

```ts
import { generateTextStep } from "@crukxdev/sdk/ai";
const { text } = await generateTextStep(ctx, "research", generateText, { model, prompt });
```

Calls with tools or structured `output` are refused; use `ctx.step` with an explicit `input`.

## Rules that matter

1. **runId is the identity.** Same runId resumes; a new runId starts fresh. Derive it from your
   domain (request id, document id), not `Date.now()` — otherwise nothing is ever resumed.
2. **`input` must contain everything that affects the result** (prompt, model, parameters,
   upstream outputs). Changed input → step re-executes. Omit `input` only if the step's result
   never changes for this run.
3. **Step names are unique per execution.** In loops use `ctx.step(\`chapter-${i}\`, ...)`.
   **Renaming a step** changes its identity: list the old name, `previousNames: ["old-name"]`
   (newest first), or resumed runs execute it again, side effects included.
4. **Return plain JSON** (objects, arrays, strings, finite numbers, booleans, null). Dates, Maps,
   class instances throw `NonSerializableError`. Convert first (`date.toISOString()`).
5. **Version code changes**: `{ version: "2" }` on a step, or `{ runId, version: "2" }` on the
   workflow, so old results are not reused for new logic.
6. **Side effects must be declared** (email, payments, writes to other systems):
   - `sideEffect: "reuse-result"` — done once; reruns return the recorded result.
   - `sideEffect: "execute-again"` — runs every time.
   - If a `reuse-result` step was interrupted mid-flight, Crukx throws
     `SideEffectUncertainError` instead of guessing. Pass `s.idempotencyKey` to APIs that
     support idempotency keys (Stripe, many email APIs).
   - `idempotencyKey: \`charge:${orderId}\`` makes the effect happen at most once per key in
     the tenant, across all runs; later steps with the key get the recorded result. Same key
     with a different `input` throws `IdempotencyConflictError`.
   - `externalDedup: true` only when fn passes `s.idempotencyKey` to an API that deduplicates
     by it: an interrupted step is then retried under the same key instead of throwing.
   - Give slow external calls `timeoutMs` and pass `s.signal` to them; a hung step otherwise
     holds its run forever.
   - Throw `FatalStepError` for failures a retry cannot fix; resume then fails fast instead of
     re-running the step (until its `input` or `version` changes).
7. **One execution per run at a time** — a concurrent call with the same runId throws
   `RunInProgressError`.
8. **Branch** from existing work: `{ runId: "alt", forkFrom: "main" }` reuses matching
   completed steps of run `main`.

## Inspect

```bash
npx crukx runs                     # recent runs, newest first
npx crukx steps research-001       # each step: status, time, output size, tokens, cost
npx crukx resume research-001      # what a rerun will reuse, repeat or refuse
npx crukx dashboard                # the same in a browser, on localhost
```

All read-only and local (no API key). Add `--json` to parse the output.

or `await crukx.getRun("research-agent", "research-001")` → run status, steps, events.
`new Crukx({ onEvent })` receives `step.executed` / `step.reused` (with `avoided` duration and
usage) / `step.failed` events.

## Serverless / multiple machines

Local SQLite state lives on one machine. On Vercel/serverless the filesystem is ephemeral: do not
rely on `.crukx/` there. Use Postgres with the driver the project already has:

```ts
import { neon } from "@neondatabase/serverless"; // or: new pg.Pool({ connectionString })
import { Crukx, PostgresStore } from "@crukxdev/sdk";

const store = new PostgresStore(neon(process.env.DATABASE_URL!));
await store.migrate(); // run once per deploy (a script), not on every request
const crukx = new Crukx({ store });
```

After a crash the run is resumable when its lease expires (30 s); retry on `RunInProgressError`.
