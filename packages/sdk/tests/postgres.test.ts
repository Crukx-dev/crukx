import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  Crukx,
  FatalStepError,
  IdempotencyConflictError,
  IdempotencyKeyInUseError,
  IntegrityError,
  LeaseLostError,
  type PostgresClient,
  PostgresStore,
  RunInProgressError,
  SideEffectUncertainError,
} from "../src/index.js";

// In-process Postgres by default. Set CRUKX_TEST_POSTGRES to a *disposable* database to run
// against a real server with real concurrent connections (CI does). Tables are truncated.
const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 10 }) : undefined;
const lite = url ? undefined : new PGlite();
const client = (pool ?? lite) as PostgresClient;
const store = new PostgresStore(client);
const crukx = new Crukx({ store });
const sql = (text: string) => client.query(text);

beforeAll(async () => {
  await store.migrate();
}, 60_000);
beforeEach(async () => {
  await sql(
    "TRUNCATE crukx_runs, crukx_steps, crukx_events, crukx_idempotency_keys",
  );
});
afterAll(async () => {
  await pool?.end();
  await lite?.close();
});

function gate() {
  let release!: () => void;
  const opened = new Promise<void>((r) => {
    release = r;
  });
  return { opened, release };
}
const key = { tenant: "t", workflow: "wf", version: "0", runId: "r" };

describe("PostgresStore", () => {
  it("migrates idempotently and concurrently, and refuses a newer schema", async () => {
    await Promise.all([store.migrate(), store.migrate(), store.migrate()]);
    await sql("INSERT INTO crukx_schema VALUES (99)");
    await expect(store.migrate()).rejects.toMatchObject({
      code: "SCHEMA_TOO_NEW",
      message: expect.stringMatching(/newer than this SDK/),
    });
    await sql("DELETE FROM crukx_schema WHERE version = 99");
  });

  it("resumes: completed steps are reused, the failed one executes", async () => {
    const calls: string[] = [];
    const wf = () =>
      crukx.workflow("wf", { runId: "r" }, async (ctx) => {
        const a = await ctx.step("a", { input: { p: 1 } }, async (s) => {
          calls.push("a");
          s.reportUsage({ inputTokens: 7, costUsd: 0.5 });
          return { text: 'quote " unicode ✓ nul \0 end', z: 1, a: [1.5] };
        });
        return ctx.step("b", { input: a }, async (s) => {
          calls.push("b");
          if (s.attempt === 1) throw new Error("time\0out");
          return s.attempt;
        });
      });
    await expect(wf()).rejects.toThrow("time");
    const failed = await crukx.getRun("wf", "r");
    expect(failed?.run).toMatchObject({ status: "failed", leaseOwner: null });
    expect(failed?.steps[1]).toMatchObject({
      status: "failed",
      error: "Error: timeout",
      output: null,
    });

    expect(await wf()).toBe(2);
    expect(calls).toEqual(["a", "b", "b"]);
    const done = await crukx.getRun("wf", "r");
    expect(done?.run.status).toBe("completed");
    expect(done?.run.createdAt).toBeTypeOf("number");
    expect(done?.steps[0]).toMatchObject({
      attempts: 1,
      usage: { inputTokens: 7, costUsd: 0.5 },
    });
    expect(done?.steps[0]?.startedAt).toBeTypeOf("number");
    expect(done?.events.map((e) => e.type)).toEqual([
      "run.started",
      "step.executed",
      "step.failed",
      "run.failed",
      "run.started",
      "step.reused",
      "step.executed",
      "run.completed",
    ]);
  });

  it("refuses a second live execution", async () => {
    const g = gate();
    const started = gate();
    const first = crukx.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("s", {}, async () => {
        started.release();
        await g.opened;
        return 1;
      }),
    );
    await started.opened;
    await expect(
      crukx.workflow("wf", { runId: "r" }, async () => 2),
    ).rejects.toThrow(RunInProgressError);
    g.release();
    expect(await first).toBe(1);
  });

  it("exactly one of many simultaneous callers gets the lease", async () => {
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, (_, i) =>
        store.acquireRun(key, `owner-${i}`, 30_000),
      ),
    );
    const won = results.filter((r) => r.status === "fulfilled");
    expect(won).toHaveLength(1);
    for (const r of results) {
      if (r.status === "rejected")
        expect(r.reason).toBeInstanceOf(RunInProgressError);
    }
  });

  it("an expired lease is taken over, and the old owner can write nothing", async () => {
    await store.acquireRun(key, "old", 30_000);
    await store.startStep(key, "old", "s", "h", null);
    expect(await store.renewLease(key, "old", 30_000)).toBe(true);
    await sql("UPDATE crukx_runs SET lease_expires = 0");
    await store.acquireRun(key, "new", 30_000);

    const lost = (p: Promise<unknown>) =>
      expect(p).rejects.toThrow(LeaseLostError);
    expect(await store.renewLease(key, "old", 30_000)).toBe(false);
    await lost(store.startStep(key, "old", "s2", "h", null));
    await lost(store.completeStep(key, "old", "s", "{}", "h", 1, null));
    await lost(store.failStep(key, "old", "s", "e", 1, null));
    await lost(store.finishRun(key, "old", "completed"));
    const step = await store.getStep(key, "s");
    expect(step).toMatchObject({ status: "running", output: null });
    await lost(store.copyStep(key, "old", { ...step, name: "s3" } as never));
    expect((await store.listSteps(key)).map((s) => s.name)).toEqual(["s"]);
    expect((await store.getRun(key))?.leaseOwner).toBe("new");
  });

  it("interrupted reuse-result side effect is not repeated", async () => {
    const k = { ...key, tenant: "default" };
    await store.acquireRun(k, "dead", 30_000);
    await store.startStep(k, "dead", "charge", "h", "reuse-result");
    await sql("UPDATE crukx_runs SET lease_expires = 0");
    await expect(
      crukx.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("charge", { sideEffect: "reuse-result" }, async () => 1),
      ),
    ).rejects.toThrow(SideEffectUncertainError);
  });

  it("detects tampered output", async () => {
    const wf = () =>
      crukx.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => ({ ok: true })),
      );
    await wf();
    await sql(`UPDATE crukx_steps SET output = '{"value":{"ok":false}}'`);
    await expect(wf()).rejects.toThrow(IntegrityError);
  });

  it("tenant B never reads or reuses tenant A's results, also when forking", async () => {
    const a = new Crukx({ store, tenant: "acme" });
    const b = new Crukx({ store, tenant: "globex" });
    await a.workflow("wf", { runId: "main" }, (ctx) =>
      ctx.step("s", { input: 1 }, async () => "secret"),
    );
    expect(await b.getRun("wf", "main")).toBeUndefined();
    const out = await b.workflow(
      "wf",
      { runId: "alt", forkFrom: "main" },
      (ctx) => ctx.step("s", { input: 1 }, async () => "mine"),
    );
    expect(out).toBe("mine");
  });

  it("forks: matching steps are reused, changed ones execute", async () => {
    const calls: string[] = [];
    const story = (runId: string, ending: string, forkFrom?: string) =>
      crukx.workflow(
        "story",
        { runId, ...(forkFrom ? { forkFrom } : {}) },
        async (ctx) => {
          const plot = await ctx.step("plot", { input: "sci-fi" }, async () => {
            calls.push("plot");
            return "p";
          });
          return ctx.step("ending", { input: [plot, ending] }, async () => {
            calls.push(ending);
            return ending;
          });
        },
      );
    await story("main", "happy");
    expect(await story("alt", "dark", "main")).toBe("dark");
    expect(await story("alt", "dark", "main")).toBe("dark");
    expect(calls).toEqual(["plot", "happy", "dark"]);
  });

  it("parallel steps in one run all record", async () => {
    const out = await crukx.workflow("wf", { runId: "r" }, (ctx) =>
      Promise.all(
        Array.from({ length: 25 }, (_, i) =>
          ctx.step(`s${i}`, { input: i }, async () => i),
        ),
      ),
    );
    expect(out).toEqual(Array.from({ length: 25 }, (_, i) => i));
    expect((await crukx.getRun("wf", "r"))?.steps).toHaveLength(25);
  });

  it("accepts drivers that return a bare array of rows (neon(), postgres.js)", async () => {
    const bare = new PostgresStore({
      query: async (text, params) => {
        const r = await client.query(text, params);
        return Array.isArray(r) ? r : r.rows;
      },
    });
    const c = new Crukx({ store: bare });
    expect(
      await c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => 1),
      ),
    ).toBe(1);
    c.close();
    expect((await store.getRun({ ...key, tenant: "default" }))?.status).toBe(
      "completed",
    );
  });
});

describe("PostgresStore idempotency keys", () => {
  const charge = (
    runId: string,
    n: { calls: number },
    opts: {
      amount?: number;
      externalDedup?: boolean;
      wait?: Promise<void>;
    } = {},
  ) =>
    crukx.workflow("checkout", { runId }, (ctx) =>
      ctx.step(
        "charge",
        {
          input: { amount: opts.amount ?? 100 },
          idempotencyKey: "charge:o1",
          externalDedup: opts.externalDedup ?? false,
        },
        async () => {
          n.calls++;
          await opts.wait;
          if (opts.amount === -1) throw new Error("declined");
          return { id: "ch_1" };
        },
      ),
    );

  it("executes once across runs, refuses a changed input, releases on failure", async () => {
    const n = { calls: 0 };
    await expect(charge("r0", n, { amount: -1 })).rejects.toThrow("declined");
    expect(await charge("r1", n)).toEqual({ id: "ch_1" });
    expect(await charge("r2", n)).toEqual({ id: "ch_1" });
    await expect(charge("r3", n, { amount: 5 })).rejects.toThrow(
      IdempotencyConflictError,
    );
    expect(n.calls).toBe(2);
    const step = (await crukx.getRun("checkout", "r2"))?.steps[0];
    expect(step?.sideEffect).toBe("reuse-result");
  });

  it("a live holder makes others fail fast; a dead one is taken over only when declared", async () => {
    const n = { calls: 0 };
    const g = gate();
    const first = charge("r1", n, { wait: g.opened });
    await expect.poll(() => n.calls).toBe(1);
    await expect(charge("r2", n)).rejects.toThrow(IdempotencyKeyInUseError);
    // Stand in for the holder dying: its lease expires.
    await sql("UPDATE crukx_runs SET lease_expires = 0 WHERE run_id = 'r1'");
    await expect(charge("r2", n)).rejects.toThrow(SideEffectUncertainError);
    expect(await charge("r2", n, { externalDedup: true })).toEqual({
      id: "ch_1",
    });
    expect(n.calls).toBe(2);
    g.release();
    // The old holder lost the key: it may not record its result.
    await expect(first).rejects.toThrow(LeaseLostError);
    expect(await charge("r4", n)).toEqual({ id: "ch_1" });
    expect(n.calls).toBe(2);
  });

  it("exactly one of many simultaneous runs claims a key", async () => {
    const n = { calls: 0 };
    const g = gate();
    const all = Promise.allSettled(
      Array.from({ length: 8 }, (_, i) =>
        charge(`p${i}`, n, { wait: g.opened }),
      ),
    );
    await new Promise((r) => setTimeout(r, 200));
    g.release();
    const results = await all;
    expect(n.calls).toBe(1);
    const failed = results.filter((r) => r.status === "rejected");
    expect(failed).toHaveLength(7);
    for (const f of failed)
      expect((f as PromiseRejectedResult).reason).toBeInstanceOf(
        IdempotencyKeyInUseError,
      );
  });

  it("a claim from an execution that lost its lease is refused", async () => {
    const k = { ...key, tenant: "default" };
    await store.acquireRun(k, "me", 30_000);
    await expect(
      store.claimIdempotencyKey(k, "someone-else", "s", "k", "h", {
        takeOver: false,
      }),
    ).rejects.toThrow(LeaseLostError);
  });
});

describe("PostgresStore retention and fatal errors", () => {
  const done = (c: Crukx, runId: string) =>
    c.workflow("wf", { runId }, (ctx) => ctx.step("s", {}, async () => runId));

  it("purges and evicts only the tenant's completed runs, with their steps and events", async () => {
    const a = new Crukx({ store, tenant: "A" });
    const b = new Crukx({ store, tenant: "B" });
    for (const id of ["a1", "a2", "a3"]) await done(a, id);
    await done(b, "b1");
    await sql(
      "UPDATE crukx_runs SET updated_at = 0 WHERE run_id IN ('a1', 'b1')",
    );
    await sql("UPDATE crukx_runs SET updated_at = 1 WHERE run_id = 'a2'");
    expect(await store.purgeCompletedRunsOlderThan("A", 60_000)).toBe(2);
    expect(await a.getRun("wf", "a1")).toBeUndefined();
    expect(await b.getRun("wf", "b1")).toBeDefined();
    expect(await store.evictOldestCompletedRun("A")).toBe(true);
    expect(await store.evictOldestCompletedRun("A")).toBe(false);
    expect((await b.getRun("wf", "b1"))?.steps).toHaveLength(1);
    const [left] = (await sql(
      "SELECT (SELECT count(*) FROM crukx_steps WHERE tenant = 'A') AS steps, (SELECT count(*) FROM crukx_events WHERE tenant = 'A') AS events",
    ).then((r) => (Array.isArray(r) ? r : r.rows))) as {
      steps: unknown;
      events: unknown;
    }[];
    expect([Number(left?.steps), Number(left?.events)]).toEqual([0, 0]);
  });

  it("never deletes a running run, and refuses a size cap it cannot measure", async () => {
    const a = new Crukx({ store, tenant: "A", retentionDays: 1 });
    await store.acquireRun({ ...key, tenant: "A", runId: "live" }, "o", 30_000);
    await sql("UPDATE crukx_runs SET updated_at = 0");
    await done(a, "x");
    expect(await a.getRun("wf", "live")).toBeDefined();
    expect(() => new Crukx({ store, maxSizeBytes: 1_000 })).toThrow(
      "cannot measure its size",
    );
  });

  it("records a fatal failure and re-executes once the step version changes", async () => {
    let n = 0;
    const wf = (version: string) =>
      crukx.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", { version }, async () => {
          n++;
          if (version === "1") throw new FatalStepError("a", "bad config");
          return "ok";
        }),
      );
    await expect(wf("1")).rejects.toThrow(FatalStepError);
    await expect(wf("1")).rejects.toThrow(
      'step "a" failed fatally: bad config',
    );
    expect(n).toBe(1);
    expect(await wf("2")).toBe("ok");
    expect((await crukx.getRun("wf", "r"))?.steps[0]?.fatal).toBe(false);
  });
});

describe.skipIf(!url)("PostgresStore on a real server", () => {
  const fixture = join(import.meta.dirname, "fixtures", "research.mjs");
  const run = (counts: string, mode: string) =>
    spawnSync(process.execPath, [fixture, url as string, counts, mode], {
      encoding: "utf8",
    });

  it("process killed mid-step: waits for the lease, then resumes without redoing work", async () => {
    const counts = join(mkdtempSync(join(tmpdir(), "crukx-")), "counts");
    expect(run(counts, "kill").status).not.toBe(0);
    const report = await crukx.getRun("research-agent", "research-001");
    expect(report?.run.status).toBe("running");
    expect(report?.steps.find((s) => s.name === "3")?.status).toBe("running");

    // The lease is still live, so nobody may take over yet.
    expect(run(counts, "ok").stderr).toContain("RunInProgressError");
    // Stand in for 30 s passing.
    await sql("UPDATE crukx_runs SET lease_expires = 0");
    const resumed = run(counts, "ok");
    expect(resumed.stdout).toContain(
      "Step 1: reused\nStep 2: reused\nStep 3: completed\nWorkflow completed",
    );
    expect(readFileSync(counts, "utf8").trim().split("\n")).toEqual([
      "1",
      "2",
      "3",
      "3",
    ]);
  }, 30_000);

  it("a write racing a takeover either commits first or is refused, never both", async () => {
    for (let i = 0; i < 50; i++) {
      const rk = { ...key, runId: `race-${i}` };
      await store.acquireRun(rk, "old", 0); // expires at once
      const [write, takeover] = await Promise.allSettled([
        store.startStep(rk, "old", "s", "old", null),
        store.acquireRun(rk, "new", 30_000),
      ]);
      expect(takeover.status).toBe("fulfilled");
      const step = await store.getStep(rk, "s");
      if (write.status === "fulfilled") expect(step?.inputHash).toBe("old");
      else {
        expect(write.reason).toBeInstanceOf(LeaseLostError);
        expect(step).toBeUndefined();
      }
    }
  }, 60_000);
});
