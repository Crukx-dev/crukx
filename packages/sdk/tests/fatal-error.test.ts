import { describe, expect, it } from "vitest";
import { Crukx, FatalStepError } from "../src/index.js";

describe("fatal vs retryable step errors", () => {
  it("marks a step fatal and never re-executes it on resume", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const calls: string[] = [];
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async (s) => {
          calls.push(`attempt:${s.attempt}`);
          throw new FatalStepError("a", new Error("bad config"));
        }),
      );
    await expect(wf()).rejects.toThrow(FatalStepError);
    expect(calls).toEqual(["attempt:1"]);
    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]).toMatchObject({
      status: "failed",
      fatal: true,
      error: expect.stringContaining("bad config"),
    });

    // Resume: fn must not be called again; the fatal error is re-thrown.
    await expect(wf()).rejects.toThrow(FatalStepError);
    expect(calls).toEqual(["attempt:1"]);
  });

  it("a non-fatal failed step is still re-executed on resume", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const calls: string[] = [];
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async (s) => {
          calls.push(`attempt:${s.attempt}`);
          if (s.attempt === 1) throw new Error("transient");
          return s.attempt;
        }),
      );
    await expect(wf()).rejects.toThrow("transient");
    expect(calls).toEqual(["attempt:1"]);
    expect(await wf()).toBe(2);
    expect(calls).toEqual(["attempt:1", "attempt:2"]);
  });
});
