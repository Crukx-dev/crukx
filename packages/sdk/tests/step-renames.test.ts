import { afterEach, describe, expect, it, vi } from "vitest";
import { Crukx, type CrukxEvent } from "../src/index.js";

afterEach(() => {
  vi.restoreAllMocks();
});

function setup() {
  const events: CrukxEvent[] = [];
  const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  return { c, events, warn };
}

describe("renaming a step", () => {
  it("previousNames reuses the record under the old name, once and for all", async () => {
    const { c, events, warn } = setup();
    let calls = 0;
    const fn = () => {
      calls++;
      return { text: "summary" };
    };
    await c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("summary", { input: { doc: 1 } }, fn),
    );
    const renamed = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step(
          "summarize",
          { input: { doc: 1 }, previousNames: ["summary"] },
          fn,
        ),
      );
    expect(await renamed()).toEqual({ text: "summary" });
    expect(await renamed()).toEqual({ text: "summary" });
    expect(calls).toBe(1);
    const reused = events.filter((e) => e.type === "step.reused");
    expect(reused[0]).toMatchObject({
      step: "summarize",
      renamedFrom: "summary",
    });
    // The second time it is found under its new name.
    expect(reused[1]).not.toHaveProperty("renamedFrom");
    const steps = (await c.getRun("wf", "r"))?.steps.map((s) => s.name);
    expect(steps).toEqual(["summary", "summarize"]);
    expect(warn).not.toHaveBeenCalled();
  });

  it("an undeclared rename executes again, and says why", async () => {
    const { c, warn } = setup();
    let calls = 0;
    const run = (name: string) =>
      c.workflow("wf", { runId: "r" }, async (ctx) => {
        await ctx.step("load", {}, () => 0);
        return ctx.step(name, { input: { doc: 1 } }, () => ++calls);
      });
    await run("summary");
    expect(await run("summarize")).toBe(2);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0]?.[0]).toContain(
      'step "summarize" executes, but run "r" has a completed step with the same input that this execution has not called: "summary". If you renamed it, add previousNames: ["summary"]',
    );
    // A normal resume does not warn; nor does a changed input.
    warn.mockClear();
    await run("summarize");
    await c.workflow("wf", { runId: "r2" }, (ctx) =>
      ctx.step("a", { input: 1 }, () => 1),
    );
    await c.workflow("wf", { runId: "r2" }, (ctx) =>
      ctx.step("b", { input: 2 }, () => 1),
    );
    expect(warn).not.toHaveBeenCalled();
  });

  it("an interrupted side effect under the old name stays uncertain, and keeps its key", async () => {
    const { c } = setup();
    const keys: string[] = [];
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("send", { sideEffect: "reuse-result", timeoutMs: 10 }, (s) => {
          keys.push(s.idempotencyKey);
          return new Promise((r) => setTimeout(r, 50));
        }),
      ),
    ).rejects.toMatchObject({ code: "STEP_TIMEOUT" });
    const renamed = (externalDedup: boolean) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step(
          "send-email",
          {
            sideEffect: "reuse-result",
            externalDedup,
            previousNames: ["send"],
          },
          (s) => {
            keys.push(s.idempotencyKey);
            return "sent";
          },
        ),
      );
    await expect(renamed(false)).rejects.toMatchObject({
      code: "SIDE_EFFECT_UNCERTAIN",
    });
    expect(await renamed(true)).toBe("sent");
    // The provider sees the same key as for the original attempt: no second email.
    expect(keys.length).toBe(2);
    expect(keys[1]).toBe(keys[0]);
  });

  it("a fatal step stays fatal under its new name, with a clean message", async () => {
    const { c } = setup();
    const { FatalStepError } = await import("../src/index.js");
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("parse", {}, () => {
          throw new FatalStepError("parse", "not a PDF");
        }),
      ),
    ).rejects.toThrow();
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("parse-pdf", { previousNames: ["parse"] }, () => 1),
      ),
    ).rejects.toThrow(/^step "parse-pdf" failed fatally: not a PDF$/);
  });

  it("a changed input executes; forks follow renames; the newest old name wins", async () => {
    const { c } = setup();
    let calls = 0;
    const fn = () => ++calls;
    await c.workflow("wf", { runId: "main" }, async (ctx) => {
      await ctx.step("v1", { input: 1 }, fn);
      await ctx.step("v2", { input: 1 }, fn);
    });
    const step = (runId: string, input: number, forkFrom?: string) =>
      c.workflow("wf", { runId, forkFrom }, (ctx) =>
        ctx.step("v3", { input, previousNames: ["v2", "v1"] }, fn),
      );
    expect(await step("main", 1)).toBe(2); // v2's result, not v1's
    expect(await step("fork", 1, "main")).toBe(2);
    expect(await step("other", 9, "main")).toBe(3);
    expect(calls).toBe(3);
  });

  it("rejects bad previousNames", async () => {
    const { c } = setup();
    for (const previousNames of [["a"], ["", "b"], ["b", "b"], "b", [1]])
      await expect(
        c.workflow("wf", { runId: "r" }, (ctx) =>
          ctx.step("a", { previousNames } as never, () => 1),
        ),
      ).rejects.toMatchObject({ code: "INVALID_ARGUMENT" });
  });
});
