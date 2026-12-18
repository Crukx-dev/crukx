import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import {
  Crukx,
  PostgresStore,
  RunInProgressError,
  type RunKey,
} from "../src/index.js";

/** Two `Crukx` instances (simulating two machines) share one Postgres
 * database. Machine A starts a run and crashes mid-step; machine B takes
 * over the expired lease, reuses the completed step, and finishes the run.
 * For serverless and multi-machine deployments state must live in shared
 * storage (Postgres), not .crukx/. */
describe("distributed / multi-machine runs (shared Postgres storage)", () => {
  it("machine B resumes machine A's run, reusing completed steps", async () => {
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
      lite.close();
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
      const first = cruxA.workflow("wf", { runId: "dist-2" }, async (ctx) =>
        ctx.step("s", {}, async () => {
          await gate;
          return 1;
        }),
      );
      // Wait until the step row exists (machine A holds a live lease).
      await new Promise((r) => setTimeout(r, 50));
      const cruxB = new Crukx({ store, tenant: "acme" });
      await expect(
        cruxB.workflow("wf", { runId: "dist-2" }, async () => 2),
      ).rejects.toThrow(RunInProgressError);
      release();
      expect(await first).toBe(1);
    } finally {
      lite.close();
    }
  });
});
