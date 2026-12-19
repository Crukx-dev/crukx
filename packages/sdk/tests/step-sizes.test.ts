import { describe, expect, it, vi } from "vitest";
import { Crukx, type CrukxEvent } from "../src/index.js";

const bytes = (s: string) => Buffer.byteLength(s, "utf8");

describe("step timing and payload sizes", () => {
  it("records input and output bytes on events and output bytes on the run report", async () => {
    const events: CrukxEvent[] = [];
    const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
    const big = "é".repeat(1000); // 2 bytes each in UTF-8
    const run = () =>
      c.workflow("wf", { runId: "r" }, async (ctx) => {
        await ctx.step("small", { input: { n: 1 } }, () => 1);
        return ctx.step("big", { input: { q: "x" }, version: "2" }, () => big);
      });
    await run();
    await run();

    const executed = events.filter((e) => e.type === "step.executed");
    expect(executed.map((e) => [e.step, e.inputBytes, e.outputBytes])).toEqual([
      ["small", bytes('{"input":{"n":1}}'), bytes('{"value":1}')],
      [
        "big",
        bytes('{"input":{"q":"x"},"version":"2"}'),
        bytes(`{"value":"${big}"}`),
      ],
    ]);
    expect(
      executed[1]?.type === "step.executed" && executed[1].outputBytes,
    ).toBe(2012);
    for (const e of executed)
      expect(e.type === "step.executed" && e.durationMs).toBeGreaterThanOrEqual(
        0,
      );

    const reused = events.filter((e) => e.type === "step.reused");
    expect(reused.map((e) => [e.step, e.outputBytes])).toEqual([
      ["small", 11],
      ["big", 2012],
    ]);

    const report = await c.getRun("wf", "r");
    expect(report?.steps.map((s) => [s.name, s.outputBytes])).toEqual([
      ["small", 11],
      ["big", 2012],
    ]);
    // Stored events carry the sizes too (what the CLI and dashboard read).
    expect(
      report?.events.find((e) => e.type === "step.executed"),
    ).toMatchObject({
      inputBytes: 17,
      outputBytes: 11,
    });
  });

  it("a failed step has its input size and no output size", async () => {
    const events: CrukxEvent[] = [];
    const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", { input: [1, 2] }, () => {
          throw new Error("boom");
        }),
      ),
    ).rejects.toThrow("boom");
    expect(events.find((e) => e.type === "step.failed")).toMatchObject({
      inputBytes: bytes('{"input":[1,2]}'),
    });
    expect((await c.getRun("wf", "r"))?.steps[0]?.outputBytes).toBeNull();
  });
});

it("lists a run's steps in execution order, even within one millisecond", async () => {
  const c = new Crukx({ dbPath: ":memory:" });
  const spy = vi.spyOn(Date, "now").mockReturnValue(1_800_000_000_000);
  try {
    await c.workflow("wf", { runId: "r" }, async (ctx) => {
      for (const name of ["zeta", "alpha", "mid"])
        await ctx.step(name, {}, () => 1);
    });
  } finally {
    spy.mockRestore();
  }
  const steps = (await c.getRun("wf", "r"))?.steps ?? [];
  expect(steps.map((s) => s.name)).toEqual(["zeta", "alpha", "mid"]);
});
