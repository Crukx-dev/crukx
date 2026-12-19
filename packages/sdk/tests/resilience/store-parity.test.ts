/**
 * Store parity: the same scripted scenarios on SqliteStore and PostgresStore must give the same
 * results, step records and event sequences. Anything one store does differently from the other
 * is a bug in one of them (or a documented difference, listed in `normalize`).
 */
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import {
  Crukx,
  type CrukxEvent,
  FatalStepError,
  type PostgresClient,
  PostgresStore,
  type RunReport,
  SqliteStore,
  type Store,
} from "../../src/index.js";

const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 4 }) : undefined;
afterAll(async () => {
  await pool?.end();
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
/** An outcome as data: the value, or the error's code. */
const outcome = (p: Promise<unknown>) =>
  p.then(
    (value) => ({ value }),
    (e: { code?: string; message?: string }) => ({
      error: e.code ?? e.message,
    }),
  );

function normalize(report: RunReport | undefined) {
  if (!report) return null;
  return {
    run: {
      status: report.run.status,
      error: report.run.error,
      version: report.run.version,
    },
    // Documented difference: SqliteStore breaks same-millisecond ties in execution order,
    // PostgresStore by name. Compare as a set.
    steps: report.steps
      .map((s) => ({
        name: s.name,
        status: s.status,
        inputHash: s.inputHash,
        sideEffect: s.sideEffect,
        output: s.output,
        outputHash: s.outputHash,
        outputBytes: s.outputBytes,
        error: s.error,
        attempts: s.attempts,
        fatal: s.fatal,
        usage: s.usage,
        timed: s.durationMs !== null,
        finished: s.finishedAt !== null,
      }))
      .sort((a, b) => a.name.localeCompare(b.name)),
    events: report.events.map((e: CrukxEvent) => {
      // Times differ between runs of the script: compare everything else.
      const {
        at: _at,
        tenant: _tenant,
        durationMs: _ms,
        avoided,
        ...rest
      } = e as CrukxEvent & {
        durationMs?: number;
        avoided?: { usage: unknown };
      };
      return avoided ? { ...rest, avoided: { usage: avoided.usage } } : rest;
    }),
  };
}

/** Runs every scenario on one store; returns what happened, as plain data. */
async function script(store: Store, tenant: string) {
  const c = new Crukx({ store, tenant });
  const out: Record<string, unknown> = {};
  const report = async (wf: string, runId: string, version = "0") =>
    normalize(await c.getRun(wf, runId, version));
  const calls: string[] = [];
  const track =
    <T>(name: string, v: T) =>
    () => {
      calls.push(name);
      return v;
    };

  // 1. Awkward values round-trip, fresh and reused.
  const awkward = {
    s: 'é😀 "\\',
    n: [0, -1.5, 1e21, 2 ** 53 - 1],
    z: null,
    o: { b: 1, a: [] },
  };
  const values = (ctx: Parameters<Parameters<Crukx["workflow"]>[2]>[0]) =>
    ctx.step("v", { input: awkward }, (s) => {
      s.reportUsage({
        inputTokens: 3,
        outputTokens: 4,
        costUsd: 0.5,
        model: "m",
      });
      return awkward;
    });
  out.awkward = [
    await c.workflow("values", { runId: "r" }, values),
    await c.workflow("values", { runId: "r" }, values),
  ];
  out.awkwardRun = await report("values", "r");

  // 2. A failed step, resumed.
  const failing = (fail: boolean) =>
    c.workflow("resume", { runId: "r" }, async (ctx) => {
      const a = await ctx.step("a", { input: 1 }, track("a", "A"));
      return ctx.step("b", { input: a }, () => {
        calls.push("b");
        if (fail) throw new Error("flaky");
        return `${a}B`;
      });
    });
  out.resume = [await outcome(failing(true)), await outcome(failing(false))];
  out.resumeRun = await report("resume", "r");

  // 3. Fatal error, refused, then fixed with a new version.
  const fatal = (version: string, fail: boolean) =>
    c.workflow("fatal", { runId: "r" }, (ctx) =>
      ctx.step("parse", { version }, () => {
        if (fail) throw new FatalStepError("parse", "not a PDF");
        return "parsed";
      }),
    );
  out.fatal = [
    await outcome(fatal("1", true)),
    await outcome(fatal("1", false)),
    await outcome(fatal("2", false)),
  ];
  out.fatalRun = await report("fatal", "r");

  // 4. Side effects: an interrupted reuse-result step is uncertain; execute-again always runs.
  const effect = (dedup: boolean, wait: number) =>
    c.workflow("effects", { runId: "r" }, async (ctx) => {
      await ctx.step(
        "again",
        { sideEffect: "execute-again" },
        track("again", 1),
      );
      return ctx.step(
        "send",
        { sideEffect: "reuse-result", externalDedup: dedup, timeoutMs: 20 },
        async (s) => {
          calls.push(`send:${s.attempt}:${s.idempotencyKey}`);
          await sleep(wait);
          return "sent";
        },
      );
    });
  out.effects = [
    await outcome(effect(false, 100)),
    await outcome(effect(false, 0)),
    await outcome(effect(true, 0)),
    await outcome(effect(false, 0)),
  ];
  await sleep(120); // let the abandoned first send finish before reading
  out.effectsRun = await report("effects", "r");

  // 5. Idempotency keys across runs: reuse, conflict, and a holder that is still running.
  const charge = (runId: string, amount: number) =>
    c.workflow("pay", { runId }, (ctx) =>
      ctx.step(
        "charge",
        { input: { amount }, idempotencyKey: "order-1" },
        track(`charge:${runId}`, { id: "ch_1", amount }),
      ),
    );
  out.keys = [
    await outcome(charge("p1", 10)),
    await outcome(charge("p2", 10)),
    await outcome(charge("p3", 99)),
  ];
  let release = () => {};
  const holder = c.workflow("pay", { runId: "p4" }, (ctx) =>
    ctx.step(
      "charge",
      { input: 1, idempotencyKey: "order-2" },
      () =>
        new Promise((r) => {
          release = () => r("held");
        }),
    ),
  );
  await sleep(50);
  out.keyInUse = await outcome(
    c.workflow("pay", { runId: "p5" }, (ctx) =>
      ctx.step("charge", { input: 1, idempotencyKey: "order-2" }, () => "dup"),
    ),
  );
  release();
  out.holder = await outcome(holder);
  out.keysRun = await report("pay", "p2");

  // 6. Forks reuse matching pure steps only.
  await c.workflow("fork", { runId: "main" }, async (ctx) => {
    await ctx.step("pure", { input: 1 }, track("pure:main", "P"));
    await ctx.step(
      "io",
      { input: 1, sideEffect: "reuse-result" },
      track("io:main", "IO"),
    );
  });
  out.fork = await c.workflow(
    "fork",
    { runId: "branch", forkFrom: "main" },
    async (ctx) => [
      await ctx.step("pure", { input: 1 }, track("pure:branch", "P")),
      await ctx.step(
        "io",
        { input: 1, sideEffect: "reuse-result" },
        track("io:branch", "IO"),
      ),
      await ctx.step("changed", { input: 2 }, track("changed:branch", "C")),
    ],
  );
  out.forkRun = await report("fork", "branch");

  // 7. A plain step that times out fails and runs again.
  const slow = (ms: number) =>
    c.workflow("timeout", { runId: "r" }, (ctx) =>
      ctx.step("slow", { timeoutMs: 20 }, async () => {
        await sleep(ms);
        return "done";
      }),
    );
  out.timeout = [await outcome(slow(100)), await outcome(slow(0))];
  out.timeoutRun = await report("timeout", "r");

  // 8. Contention: of two simultaneous executions of one run, one is refused.
  const both = await Promise.all(
    [0, 1].map(() =>
      outcome(
        c.workflow("contend", { runId: "r" }, (ctx) =>
          ctx.step("x", {}, async () => {
            await sleep(40);
            return "x";
          }),
        ),
      ),
    ),
  );
  out.contention = both.map((o) => ("error" in o ? o.error : "ok")).sort();

  // 9. Listing, and retention.
  out.list = (await c.listRuns({ status: "failed" }))
    .map((r) => `${r.workflow}/${r.runId}`)
    .sort();
  out.listByRun = (await c.listRuns({ runId: "p1" })).map((r) => r.workflow);
  await sleep(30);
  out.purged = await store.purgeCompletedRunsOlderThan?.(tenant, 10);
  out.afterPurge = (await c.listRuns())
    .map((r) => `${r.workflow}/${r.runId}/${r.status}`)
    .sort();

  // 10. Tenants are isolated.
  out.otherTenant = await new Crukx({
    store,
    tenant: `${tenant}-other`,
  }).listRuns();

  out.calls = calls;
  return out;
}

async function postgres(): Promise<Store> {
  const client = (pool ?? new PGlite()) as PostgresClient;
  const store = new PostgresStore(client);
  await store.migrate();
  return store;
}

describe("store parity: SqliteStore and PostgresStore", () => {
  it("the same scenarios give the same results, records and events", async () => {
    const tenant = `parity-${Math.random().toString(36).slice(2)}`;
    const sqlite = await script(new SqliteStore(":memory:"), tenant);
    const postgresResult = await script(await postgres(), tenant);
    expect(postgresResult).toEqual(sqlite);

    // And the shared result is the right one, not the same mistake twice.
    expect(sqlite.resume).toEqual([{ error: "flaky" }, { value: "AB" }]);
    expect(sqlite.fatal).toEqual([
      { error: "FATAL_STEP" },
      { error: "FATAL_STEP" },
      { value: "parsed" },
    ]);
    expect(sqlite.effects).toEqual([
      { error: "STEP_TIMEOUT" },
      { error: "SIDE_EFFECT_UNCERTAIN" },
      { value: "sent" },
      { value: "sent" },
    ]);
    expect(sqlite.keys).toEqual([
      { value: { id: "ch_1", amount: 10 } },
      { value: { id: "ch_1", amount: 10 } },
      { error: "IDEMPOTENCY_CONFLICT" },
    ]);
    expect([sqlite.keyInUse, sqlite.holder]).toEqual([
      { error: "IDEMPOTENCY_KEY_IN_USE" },
      { value: "held" },
    ]);
    expect(sqlite.fork).toEqual(["P", "IO", "C"]);
    expect(sqlite.timeout).toEqual([
      { error: "STEP_TIMEOUT" },
      { value: "done" },
    ]);
    expect(sqlite.contention).toEqual(["RUN_IN_PROGRESS", "ok"]);
    expect(sqlite.list).toEqual(["pay/p3", "pay/p5"]);
    expect(sqlite.otherTenant).toEqual([]);
    const calls = sqlite.calls as string[];
    expect(calls.filter((c) => c === "a")).toHaveLength(1);
    expect(calls.filter((c) => c.startsWith("charge:"))).toEqual(["charge:p1"]);
    expect(calls).toContain("io:branch");
    expect(calls).not.toContain("pure:branch");
    // The externalDedup retry used the same provider key as the timed-out attempt.
    const sends = calls.filter((c) => c.startsWith("send:"));
    expect(sends.map((s) => s.split(":")[1])).toEqual(["1", "2"]);
    expect(new Set(sends.map((s) => s.split(":")[2])).size).toBe(1);
  }, 60_000);
});
