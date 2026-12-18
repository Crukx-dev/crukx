import { describe, expect, it } from "vitest";
import {
  Crukx,
  type CrukxEvent,
  type IdempotencyClaim,
  LeaseLostError,
  RunInProgressError,
  type RunKey,
  type RunRecord,
  type SideEffectPolicy,
  type StepRecord,
  type Store,
  type Usage,
} from "../src/index.js";

/** A minimal in-memory Store implementing the public Store contract.
 * Teams can swap in DynamoDB, ClickHouse, or an existing DB the same way:
 * implement `Store` and pass it as the `store` option — no forking required. */
class MemoryStore implements Store {
  private runs = new Map<string, RunRecord>();
  private steps = new Map<string, StepRecord>();
  private stepRunKey = new Map<string, RunKey>();
  private events = new Map<string, CrukxEvent[]>();

  private rk(key: RunKey) {
    return JSON.stringify(key);
  }
  private sk(key: RunKey, name: string) {
    return `${this.rk(key)}\0${name}`;
  }
  /**
   * Every write after acquireRun checks the caller still holds the lease, so an execution
   * that was taken over can never record results. A real store must do this check and the
   * write atomically (one transaction or one conditional statement).
   */
  private fence(key: RunKey, owner: string) {
    if (this.runs.get(this.rk(key))?.leaseOwner !== owner)
      throw new LeaseLostError(key.runId);
  }

  async acquireRun(
    key: RunKey,
    owner: string,
    ttlMs: number,
    isOwnerDead: (owner: string) => boolean,
  ) {
    const now = Date.now();
    const existing = this.runs.get(this.rk(key));
    if (existing) {
      if (
        existing.leaseOwner &&
        existing.leaseOwner !== owner &&
        (existing.leaseExpires ?? 0) > now &&
        !isOwnerDead(existing.leaseOwner)
      ) {
        throw new RunInProgressError(key.runId, existing.leaseOwner);
      }
      existing.status = "running";
      existing.leaseOwner = owner;
      existing.leaseExpires = now + ttlMs;
      existing.updatedAt = now;
      existing.error = null;
      this.runs.set(this.rk(key), existing);
      return { ...existing };
    }
    const rec: RunRecord = {
      ...key,
      status: "running",
      leaseOwner: owner,
      leaseExpires: now + ttlMs,
      createdAt: now,
      updatedAt: now,
      error: null,
    };
    this.runs.set(this.rk(key), rec);
    return rec;
  }

  async renewLease(key: RunKey, owner: string, ttlMs: number) {
    const rec = this.runs.get(this.rk(key));
    if (!rec || rec.leaseOwner !== owner) return false;
    rec.leaseExpires = Date.now() + ttlMs;
    return true;
  }

  async finishRun(
    key: RunKey,
    owner: string,
    status: "completed" | "failed",
    error?: string,
  ) {
    const rec = this.runs.get(this.rk(key));
    if (!rec || rec.leaseOwner !== owner) throw new LeaseLostError(key.runId);
    rec.status = status;
    rec.error = error ?? null;
    rec.leaseOwner = null;
    rec.leaseExpires = null;
    rec.updatedAt = Date.now();
    this.runs.set(this.rk(key), rec);
  }

  // Reads return copies: callers must not be able to change stored state.
  async getRun(key: RunKey) {
    const r = this.runs.get(this.rk(key));
    return r && { ...r };
  }

  async getStep(key: RunKey, name: string) {
    const s = this.steps.get(this.sk(key, name));
    return s && { ...s };
  }

  async listSteps(key: RunKey) {
    const target = this.rk(key);
    return [...this.stepRunKey.entries()]
      .filter(([sk, k]) => this.rk(k) === target)
      .map(([sk]) => this.getStepByKey(sk))
      .filter((s): s is StepRecord => s !== undefined);
  }

  private getStepByKey(sk: string) {
    const s = this.steps.get(sk);
    return s && { ...s };
  }

  async startStep(
    key: RunKey,
    owner: string,
    name: string,
    inputHash: string,
    sideEffect: SideEffectPolicy | null,
  ) {
    this.fence(key, owner);
    const now = Date.now();
    const existing = this.steps.get(this.sk(key, name));
    const attempts = (existing?.attempts ?? 0) + 1;
    const rec: StepRecord = {
      name,
      status: "running",
      inputHash,
      sideEffect,
      output: null,
      outputHash: null,
      error: null,
      attempts,
      durationMs: null,
      usage: null,
      startedAt: now,
      finishedAt: null,
      fatal: false,
    };
    this.steps.set(this.sk(key, name), rec);
    this.stepRunKey.set(this.sk(key, name), key);
    return attempts;
  }

  async completeStep(
    key: RunKey,
    owner: string,
    name: string,
    output: string,
    outputHash: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
  ) {
    this.fence(key, owner);
    const sk = this.sk(key, name);
    const rec = this.steps.get(sk);
    if (!rec || rec.status !== "running") throw new LeaseLostError(key.runId);
    rec.status = "completed";
    rec.output = output;
    rec.outputHash = outputHash;
    rec.durationMs = durationMs;
    rec.usage = usage;
    rec.finishedAt = Date.now();
    this.steps.set(sk, rec);
  }

  async failStep(
    key: RunKey,
    owner: string,
    name: string,
    error: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
    fatal = false,
  ) {
    this.fence(key, owner);
    const sk = this.sk(key, name);
    const rec = this.steps.get(sk);
    if (!rec || rec.status !== "running") throw new LeaseLostError(key.runId);
    rec.status = "failed";
    rec.error = error;
    rec.durationMs = durationMs;
    rec.usage = usage;
    rec.finishedAt = Date.now();
    rec.fatal = fatal;
    this.steps.set(sk, rec);
  }

  async copyStep(key: RunKey, owner: string, step: StepRecord) {
    this.fence(key, owner);
    const sk = this.sk(key, step.name);
    const rec: StepRecord = {
      ...step,
      status: "completed",
      error: null,
      fatal: false,
    };
    this.steps.set(sk, rec);
    this.stepRunKey.set(sk, key);
  }

  async recordEvent(event: CrukxEvent) {
    const k = JSON.stringify({
      tenant: event.tenant,
      workflow: event.workflow,
      version: event.version,
      runId: event.runId,
    });
    const arr = this.events.get(k) ?? [];
    arr.push(event);
    this.events.set(k, arr);
  }

  async listEvents(key: RunKey) {
    return (this.events.get(this.rk(key)) ?? []).slice();
  }

  close() {}
}

describe("pluggable storage (custom Store)", () => {
  it("runs a workflow end to end through a custom Store", async () => {
    const store = new MemoryStore();
    const crukx = new Crukx({ store, tenant: "acme" });
    const result = await crukx.workflow("wf", { runId: "r1" }, async (ctx) => {
      const a = await ctx.step("a", { input: 1 }, async () => ({ n: 1 }));
      return ctx.step("b", { input: a }, async () => a.n + 1);
    });
    expect(result).toBe(2);
    const rep = await crukx.getRun("wf", "r1");
    expect(rep?.run.status).toBe("completed");
    expect(rep?.steps.map((s) => [s.name, s.status])).toEqual([
      ["a", "completed"],
      ["b", "completed"],
    ]);
    expect(rep?.events.map((e) => e.type)).toContain("run.started");
    expect(rep?.events.map((e) => e.type)).toContain("run.completed");
  });

  it("resumes: completed steps are reused, the failed one re-executes", async () => {
    const store = new MemoryStore();
    const crukx = new Crukx({ store, tenant: "acme" });
    const calls: string[] = [];
    const wf = () =>
      crukx.workflow("wf", { runId: "r1" }, async (ctx) => {
        const a = await ctx.step("a", { input: 1 }, async () => {
          calls.push("a");
          return 1;
        });
        return ctx.step("b", { input: a }, async () => {
          calls.push("b");
          throw new Error("transient");
        });
      });
    await expect(wf()).rejects.toThrow("transient");
    expect(calls).toEqual(["a", "b"]);
    // Resume: `a` reused, `b` re-executes.
    calls.length = 0;
    const b = await crukx.workflow("wf", { runId: "r1" }, async (ctx) => {
      const a = await ctx.step("a", { input: 1 }, async () => {
        calls.push("a");
        return 1;
      });
      return ctx.step("b", { input: a }, async () => {
        calls.push("b");
        return 2;
      });
    });
    expect(b).toBe(2);
    expect(calls).toEqual(["b"]);
  });

  it("refuses a second live execution of the same run", async () => {
    const store = new MemoryStore();
    const crukx = new Crukx({ store, tenant: "acme" });
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const first = crukx.workflow("wf", { runId: "r1" }, async (ctx) =>
      ctx.step("s", {}, async () => {
        await gate;
        return 1;
      }),
    );
    await expect(
      crukx.workflow("wf", { runId: "r1" }, async () => 2),
    ).rejects.toThrow(RunInProgressError);
    release();
    expect(await first).toBe(1);
    // After completion the run can resume elsewhere.
    expect(
      await crukx.workflow("wf", { runId: "r1" }, async (ctx) =>
        ctx.step("s", {}, async () => 3),
      ),
    ).toBe(1);
  });

  it("a store without claimIdempotencyKey refuses idempotencyKey steps", async () => {
    const store = new MemoryStore();
    const crukx = new Crukx({ store, tenant: "acme" });
    await expect(
      crukx.workflow("wf", { runId: "r1" }, async (ctx) =>
        ctx.step("charge", { idempotencyKey: "k" }, async () => 1),
      ),
    ).rejects.toThrow(/idempotencyKey/);
  });

  it("an execution that lost its lease cannot write (every write is fenced)", async () => {
    const store = new MemoryStore();
    const key = { tenant: "acme", workflow: "wf", version: "0", runId: "r" };
    await store.acquireRun(key, "old", 0, () => false); // expires at once
    await store.startStep(key, "old", "s", "h", null);
    await store.acquireRun(key, "new", 30_000, () => false); // takeover
    const writes = [
      store.startStep(key, "old", "t", "h", null),
      store.completeStep(key, "old", "s", '{"value":1}', "x", 1, null),
      store.failStep(key, "old", "s", "boom", 1, null),
      store.finishRun(key, "old", "completed"),
      store.copyStep(key, "old", {
        ...(await store.getStep(key, "s")),
        name: "u",
      } as StepRecord),
    ];
    for (const w of writes) await expect(w).rejects.toThrow(LeaseLostError);
    expect((await store.listSteps(key)).map((s) => [s.name, s.status])).toEqual(
      [["s", "running"]],
    );
  });
});
