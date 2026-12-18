import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import {
  Crukx,
  type CrukxEvent,
  IdempotencyConflictError,
  IdempotencyKeyInUseError,
  InvalidArgumentError,
  NonSerializableError,
  SideEffectUncertainError,
  SqliteStore,
  type Store,
} from "../src/index.js";
import { sha256 } from "../src/json.js";

const tmpDir = () => mkdtempSync(join(tmpdir(), "crukx-"));
const tmpDb = () => join(tmpDir(), "state.db");

function gate() {
  let release!: () => void;
  const opened = new Promise<void>((r) => {
    release = r;
  });
  return { opened, release };
}

/** A checkout workflow whose charge step is keyed by order id. */
function checkout(
  c: Crukx,
  calls: string[],
  opts: { amount?: number; workflow?: string; externalDedup?: boolean } = {},
) {
  return (runId: string, orderId = "order-1") =>
    c.workflow(opts.workflow ?? "checkout", { runId }, (ctx) =>
      ctx.step(
        "charge",
        {
          input: { orderId, amount: opts.amount ?? 4200 },
          idempotencyKey: `charge:${orderId}`,
          ...(opts.externalDedup ? { externalDedup: true } : {}),
        },
        async (s) => {
          calls.push(s.idempotencyKey);
          return { id: `ch_${calls.length}` };
        },
      ),
    );
}

describe("idempotencyKey", () => {
  it("executes the effect once across runs; later runs get the recorded result", async () => {
    const events: CrukxEvent[] = [];
    const c = new Crukx({ dbPath: ":memory:", onEvent: (e) => events.push(e) });
    const calls: string[] = [];
    const run = checkout(c, calls);
    expect(await run("r1")).toEqual({ id: "ch_1" });
    expect(await run("r2")).toEqual({ id: "ch_1" });
    expect(await run("r2")).toEqual({ id: "ch_1" });
    expect(calls).toHaveLength(1);
    const reused = events.filter((e) => e.type === "step.reused");
    expect(reused.map((e) => "fromRunId" in e && e.fromRunId)).toEqual([
      "r1",
      "r2",
    ]);
    // The second run records the step as its own, still marked as a side effect.
    const step = (await c.getRun("checkout", "r2"))?.steps[0];
    expect(step).toMatchObject({
      status: "completed",
      sideEffect: "reuse-result",
      attempts: 0,
    });
  });

  it("holds across workflows and workflow versions of the same tenant", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const calls: string[] = [];
    await checkout(c, calls)("r1");
    await checkout(c, calls, { workflow: "refund-then-recharge" })("r9");
    await c.workflow("checkout", { runId: "r1", version: "2" }, (ctx) =>
      ctx.step(
        "charge",
        {
          input: { orderId: "order-1", amount: 4200 },
          idempotencyKey: "charge:order-1",
        },
        async () => calls.push("v2"),
      ),
    );
    expect(calls).toHaveLength(1);
  });

  it("gives fn a provider key that is the same in every run, and differs per key", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const calls: string[] = [];
    const run = checkout(c, calls);
    await run("r1", "order-1");
    await run("r1b", "order-2");
    await c.workflow("other", { runId: "x" }, (ctx) =>
      ctx.step(
        "pay",
        { idempotencyKey: "charge:order-3", externalDedup: true },
        async (s) => {
          calls.push(s.idempotencyKey);
        },
      ),
    );
    expect(new Set(calls).size).toBe(3);
    expect(calls[0]).toMatch(/^[0-9a-f]{32}$/);
  });

  it("refuses the same key with a different input, without executing", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const calls: string[] = [];
    await checkout(c, calls)("r1");
    await expect(checkout(c, calls, { amount: 1 })("r2")).rejects.toThrow(
      IdempotencyConflictError,
    );
    expect(calls).toHaveLength(1);
  });

  it("is scoped to the tenant", async () => {
    const dbPath = tmpDb();
    const a = new Crukx({ dbPath, tenant: "acme" });
    const b = new Crukx({ dbPath, tenant: "globex" });
    const ca: string[] = [];
    const cb: string[] = [];
    await checkout(a, ca)("r1");
    await checkout(b, cb)("r1");
    expect(ca).toHaveLength(1);
    expect(cb).toHaveLength(1);
    expect(ca[0]).not.toBe(cb[0]);
    a.close();
    b.close();
  });

  it("a step that threw releases the key, so a later run executes it", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let n = 0;
    const run = (runId: string) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("send", { idempotencyKey: "email:welcome:u1" }, async () => {
          n++;
          if (n === 1) throw new Error("smtp down");
          return "sent";
        }),
      );
    await expect(run("r1")).rejects.toThrow("smtp down");
    expect(await run("r2")).toBe("sent");
    expect(await run("r3")).toBe("sent");
    expect(n).toBe(2);
  });

  it("a live execution holding the key makes a concurrent one fail fast", async () => {
    const c = new Crukx({ dbPath: tmpDb() });
    const g = gate();
    const entered = gate();
    let n = 0;
    const run = (runId: string) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("charge", { idempotencyKey: "k" }, async () => {
          n++;
          entered.release();
          await g.opened;
          return n;
        }),
      );
    const first = run("r1");
    await entered.opened;
    await expect(run("r2")).rejects.toThrow(IdempotencyKeyInUseError);
    g.release();
    expect(await first).toBe(1);
    expect(await run("r2")).toBe(1);
    expect(n).toBe(1);
  });

  it("two steps of one execution with the same key run the effect once", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let n = 0;
    const out = await c.workflow("wf", { runId: "r" }, async (ctx) => {
      const effect = async () => ++n;
      const a = await ctx.step("a", { idempotencyKey: "k" }, effect);
      const b = await ctx.step("b", { idempotencyKey: "k" }, effect);
      return [a, b];
    });
    expect(out).toEqual([1, 1]);
    expect(n).toBe(1);
  });

  it("an effect whose result could not be stored is never repeated, in any run", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    let n = 0;
    const run = (runId: string, created: () => unknown) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("charge", { idempotencyKey: "k" }, async () => {
          n++;
          return { created: created() };
        }),
      );
    await expect(run("r1", () => new Date())).rejects.toThrow(
      NonSerializableError,
    );
    await expect(run("r2", () => "today")).rejects.toThrow(
      SideEffectUncertainError,
    );
    expect(n).toBe(1);
  });

  it("validates its options", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const step = (options: object) =>
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("s", options, async () => 1),
      );
    for (const options of [
      { idempotencyKey: "" },
      { idempotencyKey: 7 },
      { idempotencyKey: "k", sideEffect: "execute-again" },
      { externalDedup: true },
      { externalDedup: true, sideEffect: "execute-again" },
      { externalDedup: "yes", sideEffect: "reuse-result" },
    ]) {
      await expect(step(options)).rejects.toThrow(InvalidArgumentError);
    }
  });

  it("refuses idempotencyKey on a store that cannot record keys", async () => {
    const inner = new SqliteStore(":memory:");
    const store = new Proxy(inner, {
      get: (t, p) =>
        p === "claimIdempotencyKey"
          ? undefined
          : Reflect.get(t, p, t).bind?.(t),
    }) as Store;
    const c = new Crukx({ store });
    await expect(
      c.workflow("wf", { runId: "r" }, (ctx) =>
        ctx.step("s", { idempotencyKey: "k" }, async () => 1),
      ),
    ).rejects.toThrow("does not support idempotencyKey");
  });
});

describe("externalDedup", () => {
  /** Leave step "charge" of run r1 "running" under a dead owner, as a SIGKILL would. */
  function interrupted(dbPath: string, withKey: boolean) {
    new Crukx({ dbPath }).close();
    const db = new DatabaseSync(dbPath);
    db.exec(
      `INSERT INTO runs VALUES ('default','wf','0','r1','running','otherhost:1:x',0,0,0,NULL);
       INSERT INTO steps (tenant,workflow,version,run_id,name,status,input_hash,side_effect,attempts,started_at)
       VALUES ('default','wf','0','r1','charge','running','${hashOfEmptyInput}','reuse-result',1,0);`,
    );
    if (withKey)
      db.exec(
        `INSERT INTO idempotency_keys (tenant,key,input_hash,status,owner,workflow,version,run_id,step,attempts,started_at)
         VALUES ('default','k','${hashOfEmptyInput}','running','otherhost:1:x','wf','0','r1','charge',1,0)`,
      );
    db.close();
  }
  // sha256(canonicalize({})), the input hash of a step with no input and no version.
  const hashOfEmptyInput =
    "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";

  it("re-executes an interrupted reuse-result step with the same provider key", async () => {
    const dbPath = tmpDb();
    interrupted(dbPath, false);
    const c = new Crukx({ dbPath });
    const keys: string[] = [];
    const run = (externalDedup: boolean) =>
      c.workflow("wf", { runId: "r1" }, (ctx) =>
        ctx.step(
          "charge",
          { sideEffect: "reuse-result", externalDedup },
          async (s) => {
            keys.push(s.idempotencyKey);
            return "ok";
          },
        ),
      );
    await expect(run(false)).rejects.toThrow(SideEffectUncertainError);
    expect(await run(true)).toBe("ok");
    expect(await run(true)).toBe("ok");
    expect(keys).toHaveLength(1);
    expect((await c.getRun("wf", "r1"))?.steps[0]?.attempts).toBe(2);
    c.close();
  });

  it("takes over a key whose holder died, from another run, only when declared", async () => {
    const dbPath = tmpDb();
    interrupted(dbPath, true);
    const c = new Crukx({ dbPath });
    let n = 0;
    const run = (runId: string, externalDedup: boolean) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step("charge", { idempotencyKey: "k", externalDedup }, async () => {
          n++;
          return "charged";
        }),
      );
    await expect(run("r2", false)).rejects.toThrow(SideEffectUncertainError);
    expect(n).toBe(0);
    expect(await run("r2", true)).toBe("charged");
    // The key is now complete: the interrupted run gets the result without executing.
    expect(await run("r1", true)).toBe("charged");
    expect(n).toBe(1);
    c.close();
  });
});

describe("schema", () => {
  const V1_SCHEMA = `
    CREATE TABLE runs (
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
      lease_owner TEXT, lease_expires INTEGER,
      created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, error TEXT,
      PRIMARY KEY (tenant, workflow, version, run_id)
    );
    CREATE TABLE steps (
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      name TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
      input_hash TEXT NOT NULL, side_effect TEXT,
      output TEXT, output_hash TEXT, error TEXT,
      attempts INTEGER NOT NULL, duration_ms INTEGER, usage TEXT,
      started_at INTEGER NOT NULL, finished_at INTEGER,
      PRIMARY KEY (tenant, workflow, version, run_id, name),
      CHECK (status <> 'completed' OR (output IS NOT NULL AND output_hash IS NOT NULL))
    );
    CREATE TABLE events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      type TEXT NOT NULL, at INTEGER NOT NULL, body TEXT NOT NULL
    );
    CREATE INDEX events_run ON events (tenant, workflow, version, run_id, id);
  `;

  it("upgrades a v1 state db in place and still inspects one read-only", async () => {
    const dbPath = tmpDb();
    const now = Date.now();
    const output = '{"value":1}';
    // Build a genuine v1 db: runs/steps/events only, no `fatal` column, user_version 1.
    const db = new DatabaseSync(dbPath);
    db.exec(V1_SCHEMA);
    db.exec("PRAGMA user_version = 1");
    db.exec(
      `INSERT INTO runs VALUES ('default','wf','0','r','completed',NULL,NULL,${now},${now},NULL)`,
    );
    db.exec(
      `INSERT INTO steps (tenant,workflow,version,run_id,name,status,input_hash,side_effect,output,output_hash,error,attempts,duration_ms,usage,started_at,finished_at)
       VALUES ('default','wf','0','r','a','completed','x',NULL,'${JSON.stringify(output)}','${sha256(
         output,
       )}',NULL,1,5,NULL,${now},${now})`,
    );
    db.close();

    // Read-only inspect works on v1 (needs only runs/steps/events).
    const ro = new SqliteStore(dbPath, { readOnly: true });
    expect(
      await ro.getRun({
        tenant: "default",
        workflow: "wf",
        version: "0",
        runId: "r",
      }),
    ).toMatchObject({ status: "completed" });
    ro.close();

    // Upgrading applies migrations 2 and 3, adding the fatal column and user_version 3.
    const up = new Crukx({ dbPath });
    const calls: string[] = [];
    await checkout(up, calls)("r1");
    up.close();
    const check = new DatabaseSync(dbPath);
    expect(check.prepare("PRAGMA user_version").get()).toEqual({
      user_version: 3,
    });
    // The fatal column now exists and defaults to 0 for existing steps.
    const col = check
      .prepare(
        `SELECT type FROM pragma_table_info('steps') WHERE name = 'fatal'`,
      )
      .get();
    expect(col).toBeDefined();
    check.close();
  });
});

describe("process killed after the provider call (real child processes)", () => {
  const fixture = join(import.meta.dirname, "fixtures", "charge.mjs");
  const run = (dir: string, runId: string, mode: string, dedup: boolean) => {
    const r = spawnSync(
      process.execPath,
      [fixture, join(dir, "state.db"), dir, runId, mode, String(dedup)],
      { encoding: "utf8" },
    );
    return { stdout: r.stdout.trim(), status: r.status, signal: r.signal };
  };
  const lines = (dir: string, f: string) =>
    existsSync(join(dir, f))
      ? readFileSync(join(dir, f), "utf8").trim().split("\n")
      : [];

  it("without externalDedup: refuses to guess; with it: retries under the same key, charging once", () => {
    const dir = tmpDir();
    const killed = run(dir, "r1", "kill", false);
    if (process.platform === "win32") expect(killed.status).toBe(1);
    else expect(killed.signal).toBe("SIGKILL");
    expect(lines(dir, "calls.log")).toHaveLength(1);

    // Another run with the same key: the first holder is dead mid-effect.
    expect(run(dir, "r2", "ok", false).stdout).toBe(
      "error SIDE_EFFECT_UNCERTAIN",
    );
    expect(run(dir, "r1", "ok", false).stdout).toBe(
      "error SIDE_EFFECT_UNCERTAIN",
    );
    expect(lines(dir, "calls.log")).toHaveLength(1);

    // The provider deduplicates by key, so retrying is safe once declared.
    const retried = run(dir, "r1", "ok", true);
    expect(retried.status).toBe(0);
    expect(retried.stdout).toMatch(/^executed charge\nresult ch_/);
    const calls = lines(dir, "calls.log");
    expect(calls).toHaveLength(2);
    expect(calls[0]).toBe(calls[1]);
    expect(lines(dir, "charges.log")).toEqual([calls[0]]);

    // Every later run, of any id, gets the recorded charge without calling the provider.
    const later = run(dir, "r3", "ok", false);
    expect(later.stdout).toBe(
      `reused charge from r1\n${retried.stdout.split("\n")[1]}`,
    );
    expect(lines(dir, "calls.log")).toHaveLength(2);
  });
});
