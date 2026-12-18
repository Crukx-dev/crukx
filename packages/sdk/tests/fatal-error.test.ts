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

  it("re-throws the recorded error with its original message", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => {
          throw new FatalStepError("a", new Error("bad config"));
        }),
      );
    const first = await wf().catch((e) => e);
    const again = await wf().catch((e) => e);
    expect(again).toBeInstanceOf(FatalStepError);
    expect(again.message).toBe(first.message);
    expect(again.message).toBe('step "a" failed fatally: bad config');
  });

  it("a fix (new step version or input) executes the step again", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const wf = (version: string, fail: boolean) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", { version }, async () => {
          if (fail) throw new FatalStepError("a", "bad config");
          return "ok";
        }),
      );
    await expect(wf("1", true)).rejects.toThrow(FatalStepError);
    await expect(wf("1", false)).rejects.toThrow(FatalStepError);
    expect(await wf("2", false)).toBe("ok");
    const step = (await c.getRun("wf", "r"))?.steps[0];
    expect(step).toMatchObject({ status: "completed", fatal: false });
  });

  it("recognises a FatalStepError from another copy of the SDK by its code", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let n = 0;
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => {
          n++;
          throw Object.assign(new Error("nope"), { code: "FATAL_STEP" });
        }),
      );
    await expect(wf()).rejects.toThrow("nope");
    await expect(wf()).rejects.toThrow(FatalStepError);
    expect(n).toBe(1);
  });
});
