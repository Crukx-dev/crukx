import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  Crukx,
  InvalidArgumentError,
  SideEffectUncertainError,
  StepTimeoutError,
} from "../src/index.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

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

  it("aborts s.signal with the StepTimeoutError", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let signal: AbortSignal | undefined;
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", { timeoutMs: 20 }, async (s) => {
          signal = s.signal;
          return new Promise(() => {});
        }),
      ),
    ).rejects.toThrow(StepTimeoutError);
    expect(signal?.aborted).toBe(true);
    expect(signal?.reason).toBeInstanceOf(StepTimeoutError);
  });

  it("a timed-out side effect is not repeated on resume: it may still have happened", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let charges = 0;
    const wf = (externalDedup: boolean) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step(
          "charge",
          { sideEffect: "reuse-result", externalDedup, timeoutMs: 20 },
          async () => {
            charges++;
            await sleep(charges === 1 ? 50 : 0);
            return "charged";
          },
        ),
      );
    await expect(wf(false)).rejects.toThrow(StepTimeoutError);
    await sleep(60); // the first charge lands after the timeout
    await expect(wf(false)).rejects.toThrow(SideEffectUncertainError);
    expect(charges).toBe(1);
    // Declared provider deduplication makes retrying safe.
    expect(await wf(true)).toBe("charged");
    expect(charges).toBe(2);
  });

  it("a timed-out keyed step keeps its key, so no other run repeats the effect", async () => {
    const c = new Crukx({
      dbPath: join(mkdtempSync(join(tmpdir(), "crukx-")), "db"),
    });
    let charges = 0;
    const wf = (runId: string) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("charge", { idempotencyKey: "k", timeoutMs: 20 }, async () => {
          charges++;
          await sleep(60);
          return "charged";
        }),
      );
    await expect(wf("r1")).rejects.toThrow(StepTimeoutError);
    await expect(wf("r2")).rejects.toThrow(SideEffectUncertainError);
    expect(charges).toBe(1);
  });

  it.each([-1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 31, "100"])(
    "rejects timeoutMs %s before executing",
    async (timeoutMs) => {
      const c = new Crukx({ dbPath: ":memory:" });
      let n = 0;
      await expect(
        c.workflow("wf", { runId: "r" }, (ctx) =>
          ctx.step("a", { timeoutMs: timeoutMs as number }, async () => ++n),
        ),
      ).rejects.toThrow(InvalidArgumentError);
      expect(n).toBe(0);
    },
  );
});
