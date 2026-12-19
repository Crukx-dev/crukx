import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it, vi } from "vitest";
import {
  Crukx,
  type CrukxEvent,
  DuplicateStepError,
  IntegrityError,
  InvalidArgumentError,
  LeaseLostError,
  NonSerializableError,
  RunInProgressError,
  SideEffectUncertainError,
  SqliteStore,
  canonicalize,
} from "../src/index.js";

const tmpDb = () => join(mkdtempSync(join(tmpdir(), "crukx-")), "state.db");

function counter() {
  const calls: string[] = [];
  const fn =
    <T>(name: string, value: T) =>
    async () => {
      calls.push(name);
      return value;
    };
  return { calls, fn };
}

describe("canonicalize", () => {
  it("sorts keys and drops undefined fields", () => {
    expect(canonicalize({ b: 1, a: { d: undefined, c: [1, "x", null] } })).toBe(
      '{"a":{"c":[1,"x",null]},"b":1}',
    );
  });
  it.each([
    [new Date(0), "Date"],
    [new Map(), "Map"],
    [Number.NaN, "not finite"],
    [10n, "bigint"],
    [() => 1, "function"],
    [[undefined], "undefined or empty slot"],
  ])("rejects %s", (v, msg) => {
    expect(() => canonicalize(v)).toThrow(NonSerializableError);
    expect(() => canonicalize(v)).toThrow(msg);
  });
  it("rejects sparse arrays instead of storing unparseable JSON", () => {
    const a: string[] = [];
    a[2] = "x";
    expect(() => canonicalize(a)).toThrow("$[0]: undefined or empty slot");
  });

  it("rejects cycles but allows shared references", () => {
    const shared = { x: 1 };
    expect(canonicalize({ a: shared, b: shared })).toBe(
      '{"a":{"x":1},"b":{"x":1}}',
    );
    const cyc: Record<string, unknown> = {};
    cyc.self = cyc;
    expect(() => canonicalize(cyc)).toThrow("circular");
  });
});

describe("workflow execution", () => {
  it("runs steps and returns the result", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const r = await c.workflow("wf", { runId: "r1" }, async (ctx) => {
      const a = await ctx.step("a", { input: 1 }, async () => ({ n: 1 }));
      return ctx.step("b", { input: a }, async () => a.n + 1);
    });
    expect(r).toBe(2);
    const rep = await c.getRun("wf", "r1");
    expect(rep?.run.status).toBe("completed");
    expect(rep?.run.leaseOwner).toBeNull();
    expect(rep?.steps.map((s) => [s.name, s.status])).toEqual([
      ["a", "completed"],
      ["b", "completed"],
    ]);
  });

  it("returns the same JSON shape on first execution and on reuse", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const wf = () =>
      c.workflow("wf", { runId: "r1" }, (ctx) =>
        ctx.step("a", {}, async () => ({ x: undefined, y: 1 })),
      );
    const first = await wf();
    const second = await wf();
    expect(first).toEqual({ y: 1 });
    expect(Object.keys(first)).toEqual(["y"]);
    expect(second).toEqual(first);
  });

  it("supports steps that return undefined", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const { calls } = counter();
    const wf = () =>
      c.workflow("wf", { runId: "r1" }, (ctx) =>
        ctx.step("void", {}, async () => {
          calls.push("void");
        }),
      );
    expect(await wf()).toBeUndefined();
    expect(await wf()).toBeUndefined();
    expect(calls).toEqual(["void"]);
  });

  it("validates arguments", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    await expect(c.workflow("", { runId: "r" }, async () => 1)).rejects.toThrow(
      InvalidArgumentError,
    );
    await expect(
      c.workflow("wf", { runId: "" }, async () => 1),
    ).rejects.toThrow(InvalidArgumentError);
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", { sideEffect: "maybe" as never }, async () => 1),
      ),
    ).rejects.toThrow(InvalidArgumentError);
    expect(() => new Crukx({ dbPath: ":memory:", tenant: "" })).toThrow(
      InvalidArgumentError,
    );
  });

  it("rejects duplicate step names within one execution", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    await expect(
      c.workflow("wf", { runId: "r" }, async (ctx) => {
        await ctx.step("a", {}, async () => 1);
        await ctx.step("a", {}, async () => 2);
      }),
    ).rejects.toThrow(DuplicateStepError);
  });

  it("marks a step failed when its output is not JSON, and rethrows", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => new Date()),
      ),
    ).rejects.toThrow(NonSerializableError);
    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]?.status).toBe("failed");
    expect(rep?.run.status).toBe("failed");
  });
});

describe("reuse and invalidation", () => {
  async function twice(opts1: object, opts2: object, wf2 = "wf", v2 = "0") {
    const c = new Crukx({ dbPath: ":memory:" });
    const { calls, fn } = counter();
    await c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("a", opts1, fn("a", 1)),
    );
    await c.workflow(wf2, { runId: "r", version: v2 }, (ctx) =>
      ctx.step("a", opts2, fn("a", 1)),
    );
    return calls.length;
  }

  it("reuses a completed step with identical input", async () => {
    expect(
      await twice(
        { input: { p: "x", model: "m1" } },
        { input: { model: "m1", p: "x" } },
      ),
    ).toBe(1);
  });
  it("changed input invalidates", async () => {
    expect(await twice({ input: { p: "x" } }, { input: { p: "y" } })).toBe(2);
  });
  it("changed model configuration invalidates", async () => {
    expect(
      await twice(
        { input: { p: "x", model: "m1" } },
        { input: { p: "x", model: "m2" } },
      ),
    ).toBe(2);
  });
  it("changed step version invalidates", async () => {
    expect(await twice({ version: "1" }, { version: "2" })).toBe(2);
  });
  it("changed workflow version is isolated", async () => {
    expect(await twice({}, {}, "wf", "1")).toBe(2);
  });
  it("different workflow name is isolated", async () => {
    expect(await twice({}, {}, "other")).toBe(2);
  });

  it("re-executes a step that failed before", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let n = 0;
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async (s) => {
          n++;
          if (s.attempt === 1) throw new Error("timeout");
          return s.attempt;
        }),
      );
    await expect(wf()).rejects.toThrow("timeout");
    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]).toMatchObject({
      status: "failed",
      error: "Error: timeout",
      output: null,
    });
    expect(await wf()).toBe(2);
    expect(n).toBe(2);
  });
});

describe("side effects", () => {
  it("reuse-result: completed effect is not repeated", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const { calls, fn } = counter();
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("email", { sideEffect: "reuse-result" }, fn("email", "sent")),
      );
    await wf();
    await wf();
    expect(calls).toEqual(["email"]);
  });

  it("execute-again: always executes", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const { calls, fn } = counter();
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("ping", { sideEffect: "execute-again" }, fn("ping", 1)),
      );
    await wf();
    await wf();
    expect(calls).toEqual(["ping", "ping"]);
  });

  it("interrupted reuse-result effect raises SideEffectUncertainError instead of guessing", async () => {
    const dbPath = tmpDb();
    // Simulate a crash mid-effect: the step row is left "running" by a dead process.
    const db = new DatabaseSync(dbPath);
    new Crukx({ dbPath }).close();
    db.exec(
      `INSERT INTO runs VALUES ('default','wf','0','r','running','otherhost:1:x',0,0,0,NULL)`,
    );
    const c0 = new Crukx({ dbPath });
    // run row exists with expired lease; create the interrupted step through a real execution path:
    db.exec(`INSERT INTO steps (tenant,workflow,version,run_id,name,status,input_hash,side_effect,attempts,started_at)
             VALUES ('default','wf','0','r','charge','running','x','reuse-result',1,0)`);
    db.close();
    const { calls, fn } = counter();
    await expect(
      c0.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("charge", { sideEffect: "reuse-result" }, fn("charge", 1)),
      ),
    ).rejects.toThrow(SideEffectUncertainError);
    expect(calls).toEqual([]);
    // The operator can explicitly choose to execute again.
    await c0.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("charge", { sideEffect: "execute-again" }, fn("charge", 1)),
    );
    expect(calls).toEqual(["charge"]);
  });

  it("reuse-result step whose result cannot be stored is never repeated", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let charges = 0;
    const wf = (created: () => unknown) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("charge", { sideEffect: "reuse-result" }, async () => {
          charges++;
          return { id: "ch_1", created: created() };
        }),
      );
    await expect(wf(() => new Date())).rejects.toThrow(NonSerializableError);
    await expect(wf(() => "2026-12-08")).rejects.toThrow(
      SideEffectUncertainError,
    );
    expect(charges).toBe(1);
  });

  it("idempotencyKey changes when the step input changes", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const keys: string[] = [];
    const wf = (amount: number) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("charge", { input: { amount } }, async (s) => {
          keys.push(s.idempotencyKey);
          return amount;
        }),
      );
    await wf(100);
    await wf(200);
    expect(keys).toHaveLength(2);
    expect(keys[0]).not.toBe(keys[1]);
  });

  it("idempotencyKey is stable per run+step and differs across runs", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const keys: string[] = [];
    const wf = (runId: string) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("a", { sideEffect: "execute-again" }, async (s) => {
          keys.push(s.idempotencyKey);
        }),
      );
    await wf("r1");
    await wf("r1");
    await wf("r2");
    expect(keys[0]).toBe(keys[1]);
    expect(keys[0]).not.toBe(keys[2]);
  });
});

describe("integrity", () => {
  it("detects tampered stored output", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath });
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => ({ ok: true })),
      );
    await wf();
    const db = new DatabaseSync(dbPath);
    db.exec(`UPDATE steps SET output = '{"value":{"ok":false}}'`);
    db.close();
    await expect(wf()).rejects.toThrow(IntegrityError);
  });

  it("schema forbids a completed step without output", () => {
    const dbPath = tmpDb();
    new Crukx({ dbPath }).close();
    const db = new DatabaseSync(dbPath);
    expect(() =>
      db.exec(`INSERT INTO steps (tenant,workflow,version,run_id,name,status,input_hash,attempts,started_at)
               VALUES ('t','w','0','r','a','completed','h',1,0)`),
    ).toThrow(/CHECK constraint/);
    db.close();
  });

  it("refuses a database written by a newer SDK", () => {
    const dbPath = tmpDb();
    new Crukx({ dbPath }).close();
    const db = new DatabaseSync(dbPath);
    db.exec("PRAGMA user_version = 99");
    db.close();
    expect(() => new Crukx({ dbPath })).toThrow(/newer than this SDK/);
    try {
      new Crukx({ dbPath });
    } catch (e) {
      expect((e as { code?: string }).code).toBe("SCHEMA_TOO_NEW");
    }
  });
});

describe("tenant isolation", () => {
  it("tenants never see or reuse each other's results", async () => {
    const dbPath = tmpDb();
    const a = new Crukx({ dbPath, tenant: "acme" });
    const b = new Crukx({ dbPath, tenant: "globex" });
    const { calls, fn } = counter();
    await a.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("s", { input: 1 }, fn("acme", "secret")),
    );
    const out = await b.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("s", { input: 1 }, fn("globex", "mine")),
    );
    expect(out).toBe("mine");
    expect(calls).toEqual(["acme", "globex"]);
    expect(await b.getRun("wf", "r")).toMatchObject({
      run: { tenant: "globex" },
    });
    expect((await b.getRun("wf", "r"))?.steps[0]?.output).toBe(
      '{"value":"mine"}',
    );
  });
});

describe("concurrency", () => {
  it("an execution that lost its lease cannot record a result (fencing)", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath });
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const stale = c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("s", {}, () => gate.then(() => "stale")),
    );
    await vi.waitFor(async () =>
      expect((await c.getRun("wf", "r"))?.steps.length).toBe(1),
    );
    // Another owner takes over the lease (e.g. ours expired during a GC pause).
    const db = new DatabaseSync(dbPath);
    db.exec("UPDATE runs SET lease_owner = 'otherhost:1:new'");
    db.close();
    release();
    await expect(stale).rejects.toThrow(LeaseLostError);
    const rep = await c.getRun("wf", "r");
    expect(rep?.steps[0]).toMatchObject({ status: "running", output: null });
    expect(rep?.run.leaseOwner).toBe("otherhost:1:new");
  });

  it("a second concurrent execution of the same run is refused", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const first = c.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("slow", {}, () => gate.then(() => 1)),
    );
    await vi.waitFor(async () =>
      expect((await c.getRun("wf", "r"))?.steps.length).toBe(1),
    );
    await expect(
      c.workflow("wf", { runId: "r" }, async () => 2),
    ).rejects.toThrow(RunInProgressError);
    release();
    expect(await first).toBe(1);
  });

  it("two processes' worth of stores on one file cannot both hold the lease", async () => {
    const dbPath = tmpDb();
    const a = new Crukx({ dbPath });
    const b = new Crukx({ dbPath });
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const first = a.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("s", {}, () => gate.then(() => "a")),
    );
    await vi.waitFor(async () =>
      expect((await a.getRun("wf", "r"))?.steps.length).toBe(1),
    );
    await expect(
      b.workflow("wf", { runId: "r" }, async () => "b"),
    ).rejects.toThrow(RunInProgressError);
    release();
    expect(await first).toBe("a");
    // After completion the lease is released and the run can resume elsewhere.
    expect(
      await b.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("s", {}, async () => "b"),
      ),
    ).toBe("a");
  });

  it("different runs execute concurrently", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const rs = await Promise.all(
      ["r1", "r2", "r3"].map((id) =>
        c.workflow("wf", { runId: id }, (ctx) =>
          ctx.step("s", {}, async () => id),
        ),
      ),
    );
    expect(rs).toEqual(["r1", "r2", "r3"]);
  });
});

describe("fork", () => {
  it("never copies a corrupted source step into the new run", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath });
    const { calls, fn } = counter();
    await c.workflow("wf", { runId: "main" }, (ctx) =>
      ctx.step("a", {}, fn("a", 1)),
    );
    const db = new DatabaseSync(dbPath);
    db.exec(`UPDATE steps SET output = '{"value":2}'`);
    db.close();
    const unhandled = vi.fn();
    process.on("unhandledRejection", unhandled);
    await expect(
      c.workflow("wf", { runId: "alt", forkFrom: "main" }, (ctx) =>
        ctx.step("a", {}, fn("a", 1)),
      ),
    ).rejects.toThrow(IntegrityError);
    await new Promise((r) => setTimeout(r, 10));
    process.off("unhandledRejection", unhandled);
    expect(unhandled).not.toHaveBeenCalled();
    expect((await c.getRun("wf", "alt"))?.steps).toEqual([]);
    expect(calls).toEqual(["a"]);
  });

  it("branches from completed work: matching steps reused, changed step executes", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const { calls, fn } = counter();
    const story = (runId: string, ending: string, forkFrom?: string) =>
      c.workflow(
        "story",
        { runId, ...(forkFrom ? { forkFrom } : {}) },
        async (ctx) => {
          const world = await ctx.step(
            "world",
            { input: "sci-fi" },
            fn("world", "w"),
          );
          const plot = await ctx.step(
            "plot",
            { input: world },
            fn("plot", "p"),
          );
          const notify = await ctx.step(
            "notify",
            { sideEffect: "reuse-result" },
            fn("notify", 1),
          );
          return [
            plot,
            notify,
            await ctx.step(
              "ending",
              { input: ending },
              fn(`ending:${ending}`, ending),
            ),
          ];
        },
      );
    await story("main", "happy");
    expect(await story("alt", "dark", "main")).toEqual(["p", 1, "dark"]);
    expect(calls).toEqual([
      "world",
      "plot",
      "notify",
      "ending:happy",
      "notify",
      "ending:dark",
    ]);
    // Forked steps are now part of the new run: rerunning it executes nothing.
    await story("alt", "dark", "main");
    expect(calls.length).toBe(6);
  });
});

describe("telemetry", () => {
  it("a failing event write never fails a step whose result is stored", async () => {
    const err = vi.spyOn(console, "error").mockImplementation(() => {});
    const store = new SqliteStore(":memory:");
    store.recordEvent = async () => {
      throw new Error("disk full");
    };
    const c = new Crukx({ store });
    expect(
      await c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => 1),
      ),
    ).toBe(1);
    // The original step error is what the caller sees, not the telemetry error.
    await expect(
      c.workflow("wf", { runId: "r2" }, (ctx) =>
        ctx.step("a", {}, async () => {
          throw new Error("model timeout");
        }),
      ),
    ).rejects.toThrow("model timeout");
    const rep = await c.getRun("wf", "r");
    expect(rep?.run.status).toBe("completed");
    expect(rep?.run.leaseOwner).toBeNull();
    expect(err).toHaveBeenCalled();
    err.mockRestore();
  });

  it("emits executed/reused events with real usage and avoided cost", async () => {
    const events: CrukxEvent[] = [];
    const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
    const wf = () =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("llm", { input: "p" }, async (s) => {
          s.reportUsage({
            inputTokens: 100,
            outputTokens: 20,
            costUsd: 0.001,
            model: "m",
          });
          s.reportUsage({ inputTokens: 5, costUsd: 0.0005 });
          return "out";
        }),
      );
    await wf();
    await wf();
    expect(events.map((e) => e.type)).toEqual([
      "run.started",
      "step.executed",
      "run.completed",
      "run.started",
      "step.reused",
      "run.completed",
    ]);
    const executed = events[1] as Extract<
      CrukxEvent,
      { type: "step.executed" }
    >;
    expect(executed.usage).toEqual({
      inputTokens: 105,
      outputTokens: 20,
      costUsd: 0.0015,
      model: "m",
    });
    const reused = events[4] as Extract<CrukxEvent, { type: "step.reused" }>;
    expect(reused.avoided.usage).toEqual(executed.usage);
    expect(reused.avoided.durationMs).toBe(executed.durationMs);
    expect((await c.getRun("wf", "r"))?.events.length).toBe(6);
  });

  it("records usage reported before a step failed", async () => {
    const events: CrukxEvent[] = [];
    const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("llm", {}, async (s) => {
          s.reportUsage({ inputTokens: 50000, costUsd: 1.2 });
          throw new Error("bad JSON from model");
        }),
      ),
    ).rejects.toThrow("bad JSON");
    const failed = events.find((e) => e.type === "step.failed");
    expect(failed).toMatchObject({
      usage: { inputTokens: 50000, costUsd: 1.2 },
    });
    expect((await c.getRun("wf", "r"))?.steps[0]?.usage).toEqual({
      inputTokens: 50000,
      costUsd: 1.2,
    });
  });

  it("a throwing onEvent handler does not fail the workflow", async () => {
    const err = vi.spyOn(console, "error").mockImplementation(() => {});
    const c = new Crukx({
      dbPath: ":memory:",
      onEvent: () => {
        throw new Error("boom");
      },
    });
    expect(
      await c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => 1),
      ),
    ).toBe(1);
    expect(err).toHaveBeenCalled();
    err.mockRestore();
  });
});
