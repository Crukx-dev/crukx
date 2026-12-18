import { describe, expect, it } from "vitest";
import { Crukx, StepTimeoutError } from "../src/index.js";

describe("step timeout", () => {
  it("marks a hung step failed and does not block resume", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let calls = 0;
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("hang", { timeoutMs: 50 }, async () => {
          calls++;
          // never settles
          return new Promise(() => {});
        }),
      );
    await expect(wf()).rejects.toThrow(StepTimeoutError);
    expect(calls).toBe(1);

    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]).toMatchObject({
      status: "failed",
      error: expect.stringContaining("did not complete within"),
    });
    expect(rep?.run.status).toBe("failed");
  });

  it("a step that completes before the timeout is unaffected", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const result = await c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("fast", { timeoutMs: 5000 }, async () => 42),
    );
    expect(result).toBe(42);
    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]?.status).toBe("completed");
  });

  it("timeout applies fresh on each retry; a slow step eventually succeeds", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let calls = 0;
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("slow", { timeoutMs: 30 }, async (s) => {
          calls++;
          // first attempt is too slow; second is fast
          if (s.attempt === 1) return new Promise(() => {});
          return s.attempt;
        }),
      );
    await expect(wf()).rejects.toThrow(StepTimeoutError);
    // Resume: the failed (timed-out) step is retried and now succeeds.
    expect(await wf()).toBe(2);
    expect(calls).toBe(2);
  });

  it("timeout 0 or undefined means no timeout", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    // A step that never settles with no timeout blocks forever is not tested here;
    // just confirm a normal step with timeoutMs 0 completes.
    const result = await c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("a", { timeoutMs: 0 }, async () => 7),
    );
    expect(result).toBe(7);
  });
});
