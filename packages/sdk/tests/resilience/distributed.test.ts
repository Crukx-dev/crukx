import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import {
  Crukx,
  PostgresStore,
  RunInProgressError,
  type RunKey,
} from "../../src/index.js";

/**
 * Two `Crukx` instances share one Postgres database, as two machines would. These run in one
 * process: the interrupted state of machine A is written through the store. The suite below
 * proves the same with real processes killed mid-step, against a real server.
 */
describe("distributed runs on shared Postgres storage (in-process)", () => {
  it("instance B resumes instance A's interrupted run, reusing completed steps", async () => {
    const lite = new PGlite();
    const store = new PostgresStore(lite);
    await store.migrate();
    const key: RunKey = {
      tenant: "acme",
      workflow: "wf",
      version: "0",
      runId: "dist-1",
    };
    const ownerA = "machineA:1000:uuid-a";
    const ownerB = "machineB:2000:uuid-b";
    const callsA: string[] = [];
    const callsB: string[] = [];

    try {
      // --- Machine A: execute step 1 to completion ---
      const cruxA = new Crukx({ store, tenant: "acme" });
      await cruxA.workflow("wf", { runId: "dist-1" }, async (ctx) =>
        ctx.step("s1", {}, async () => {
          callsA.push("s1");
          return 1;
        }),
      );

      // --- Machine A crashes mid-step-2 ---
      // Reopen the run as running (machine A holds the lease), leave step 2
      // "running", then let machine A's lease expire (process gone).
      await store.acquireRun(key, ownerA, 30_000);
      await store.startStep(key, ownerA, "s2", "deadbeef", null);
      await lite.query(
        "UPDATE crukx_runs SET lease_expires = 0 WHERE run_id = $1",
        [key.runId],
      );
      // Machine A is gone; its in-flight step 2 is lost.

      // --- Machine B: resume on the same shared database ---
      const cruxB = new Crukx({ store, tenant: "acme" });
      const result = await cruxB.workflow(
        "wf",
        { runId: "dist-1" },
        async (ctx) => {
          const s1 = await ctx.step("s1", {}, async () => {
            callsB.push("s1");
            return 999;
          });
          const s2 = await ctx.step("s2", {}, async () => {
            callsB.push("s2");
            return 2;
          });
          return s1 + s2;
        },
      );

      expect(result).toBe(3);
      // Machine A ran s1 once; machine B reused s1 and ran only s2.
      expect(callsA).toEqual(["s1"]);
      expect(callsB).toEqual(["s2"]);
      const rep = await cruxB.getRun("wf", "dist-1");
      expect(rep?.run.status).toBe("completed");
      expect(rep?.steps.map((s) => [s.name, s.status])).toEqual([
        ["s1", "completed"],
        ["s2", "completed"],
      ]);
    } finally {
      await lite.close();
    }
  });

  it("a second live machine is refused the same run (lease contention)", async () => {
    const lite = new PGlite();
    const store = new PostgresStore(lite);
    await store.migrate();
    const key: RunKey = {
      tenant: "acme",
      workflow: "wf",
      version: "0",
      runId: "dist-2",
    };
    try {
      const cruxA = new Crukx({ store, tenant: "acme" });
      let release!: () => void;
      const gate = new Promise<void>((r) => {
        release = r;
      });
      let entered!: () => void;
      const running = new Promise<void>((r) => {
        entered = r;
      });
      const first = cruxA.workflow("wf", { runId: "dist-2" }, async (ctx) =>
        ctx.step("s", {}, async () => {
          entered();
          await gate;
          return 1;
        }),
      );
      await running; // A holds a live lease and is mid-step.
      const cruxB = new Crukx({ store, tenant: "acme" });
      await expect(
        cruxB.workflow("wf", { runId: "dist-2" }, async () => 2),
      ).rejects.toThrow(RunInProgressError);
      release();
      expect(await first).toBe(1);
    } finally {
      await lite.close();
    }
  });
});

const url = process.env.CRUKX_TEST_POSTGRES;

describe.skipIf(!url)(
  "distributed runs across real processes (real server)",
  () => {
    const fixture = join(import.meta.dirname, "..", "fixtures", "charge.mjs");
    const run = (dir: string, runId: string, mode: string, dedup: boolean) => {
      const r = spawnSync(
        process.execPath,
        [fixture, url as string, dir, runId, mode, String(dedup)],
        { encoding: "utf8" },
      );
      return { stdout: r.stdout.trim(), signal: r.signal };
    };
    const lines = (dir: string, f: string) =>
      existsSync(join(dir, f))
        ? readFileSync(join(dir, f), "utf8").trim().split("\n")
        : [];

    it("a machine killed after charging is taken over by another, charging exactly once", async () => {
      const { default: pg } = await import("pg");
      const db = new pg.Pool({ connectionString: url, max: 1 });
      try {
        await new PostgresStore(db).migrate();
        await db.query(
          "DELETE FROM crukx_idempotency_keys WHERE key = 'charge:order-1'",
        );
        await db.query("DELETE FROM crukx_steps WHERE workflow = 'checkout'");
        await db.query("DELETE FROM crukx_runs WHERE workflow = 'checkout'");
        const dir = mkdtempSync(join(tmpdir(), "crukx-"));

        // Machine A: charges, then dies before Crukx records the result.
        const killed = run(dir, "m-a", "kill", false);
        if (process.platform !== "win32") expect(killed.signal).toBe("SIGKILL");
        // Its lease is still live: machine B must wait, not guess.
        expect(run(dir, "m-a", "ok", true).stdout).toBe(
          "error RUN_IN_PROGRESS",
        );
        // Stand in for 30 s passing.
        await db.query("UPDATE crukx_runs SET lease_expires = 0");
        // Machine B, same run: the effect may have happened, so it refuses...
        expect(run(dir, "m-a", "ok", false).stdout).toBe(
          "error SIDE_EFFECT_UNCERTAIN",
        );
        // ...unless the provider deduplicates by key, which makes the retry safe.
        const resumed = run(dir, "m-a", "ok", true);
        expect(resumed.stdout).toMatch(/^executed charge\nresult ch_/);
        // Machine C, another run of the same order: reused, provider not called.
        expect(run(dir, "m-c", "ok", false).stdout).toMatch(
          /^reused charge from m-a\n/,
        );
        const calls = lines(dir, "calls.log");
        expect(calls).toHaveLength(2);
        expect(lines(dir, "charges.log")).toEqual([calls[0]]);
      } finally {
        await db.end();
      }
    }, 60_000);
  },
);
