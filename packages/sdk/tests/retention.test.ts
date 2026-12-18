import { mkdtempSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { Crukx, InvalidArgumentError, SqliteStore } from "../src/index.js";

const tmpDb = () => join(mkdtempSync(join(tmpdir(), "crukx-")), "state.db");

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

async function completeRun(c: Crukx, runId: string) {
  await c.workflow("wf", { runId }, (ctx) => ctx.step("s", {}, async () => 1));
}

describe("retention (purge completed runs older than N days)", () => {
  it("purges completed runs older than retentionDays on workflow start", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath, retentionDays: 1 });
    await completeRun(c, "old");
    // Backdate the old run so it is older than the retention window.
    const db = new DatabaseSync(dbPath);
    db.exec(
      `UPDATE runs SET updated_at = ${Date.now() - 2 * ONE_DAY_MS} WHERE run_id = 'old'`,
    );
    db.close();
    // A recent run, then a third run that triggers eviction.
    await completeRun(c, "recent");
    await completeRun(c, "r3");

    expect(await c.getRun("wf", "old")).toBeUndefined();
    expect(await c.getRun("wf", "recent")).toBeDefined();
    expect(await c.getRun("wf", "r3")).toBeDefined();
  });

  it("never touches running runs", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath, retentionDays: 1 });
    // Leave a run running by backdating its lease and never finishing it.
    const db = new DatabaseSync(dbPath);
    db.exec(
      `INSERT INTO runs VALUES ('default','wf','0','stale','running','otherhost:1:x',
       ${Date.now() - 2 * ONE_DAY_MS}, 0, 0, NULL)`,
    );
    db.close();
    await completeRun(c, "r1");
    // The stale running run must not be purged.
    const rep = await c.getRun("wf", "stale");
    expect(rep).toBeDefined();
    expect(rep?.run.status).toBe("running");
    expect(await c.getRun("wf", "r1")).toBeDefined();
  });

  it("retentionDays undefined means no purging", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath });
    await completeRun(c, "a");
    const db = new DatabaseSync(dbPath);
    db.exec(`UPDATE runs SET updated_at = ${Date.now() - 100 * ONE_DAY_MS}`);
    db.close();
    await completeRun(c, "b");
    expect(await c.getRun("wf", "a")).toBeDefined();
  });
});

describe("maxSizeBytes cap (evict oldest completed runs)", () => {
  it("evicts oldest completed runs until under the size cap", async () => {
    const dbPath = tmpDb();
    // 1 byte: any non-empty db is over the cap, so every completed run is evicted at each start.
    const c = new Crukx({ dbPath, maxSizeBytes: 1 });
    await completeRun(c, "a");
    await completeRun(c, "b");
    await completeRun(c, "c");

    expect(await c.getRun("wf", "a")).toBeUndefined();
    expect(await c.getRun("wf", "b")).toBeUndefined();
    expect(await c.getRun("wf", "c")).toBeDefined();
  });

  it("maxSizeBytes undefined means no eviction", async () => {
    const dbPath = tmpDb();
    const c = new Crukx({ dbPath });
    await completeRun(c, "a");
    await completeRun(c, "b");
    expect(await c.getRun("wf", "a")).toBeDefined();
    expect(await c.getRun("wf", "b")).toBeDefined();
  });
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const fileBytes = (dbPath: string) =>
  ["", "-wal", "-shm"].reduce((n, x) => {
    try {
      return n + statSync(dbPath + x).size;
    } catch {
      return n;
    }
  }, 0);

describe("retention and size-cap review fixes", () => {
  it("0 disables, as documented: nothing is purged or evicted", async () => {
    const c = new Crukx({ dbPath: tmpDb(), retentionDays: 0, maxSizeBytes: 0 });
    await completeRun(c, "a");
    await sleep(5);
    await completeRun(c, "b");
    expect(await c.getRun("wf", "a")).toBeDefined();
  });

  it.each([
    { retentionDays: -1 },
    { retentionDays: Number.NaN },
    { retentionDays: "7" },
    { maxSizeBytes: Number.POSITIVE_INFINITY },
  ])("rejects %o", (options) => {
    expect(
      () => new Crukx({ dbPath: ":memory:", ...(options as object) }),
    ).toThrow(InvalidArgumentError);
  });

  it("refuses a size cap on a store that cannot measure itself", () => {
    const inner = new SqliteStore(":memory:");
    const store = new Proxy(inner, {
      get: (t, p) =>
        p === "usedBytes" ? undefined : Reflect.get(t, p, t).bind?.(t),
    });
    expect(() => new Crukx({ store, maxSizeBytes: 1000 })).toThrow(
      "cannot measure its size",
    );
  });

  it("only deletes the configured tenant's runs", async () => {
    const dbPath = tmpDb();
    const b = new Crukx({ dbPath, tenant: "B" });
    await completeRun(b, "b1");
    const db = new DatabaseSync(dbPath);
    db.exec("UPDATE runs SET updated_at = 0");
    db.close();
    const a = new Crukx({
      dbPath,
      tenant: "A",
      retentionDays: 1,
      maxSizeBytes: 1,
    });
    await completeRun(a, "a1");
    await completeRun(a, "a2");
    expect(await b.getRun("wf", "b1")).toBeDefined();
    expect(await a.getRun("wf", "a1")).toBeUndefined();
  });

  it("evicts only until under a realistic cap, then shrinks the files", async () => {
    const dbPath = tmpDb();
    const big = "x".repeat(50_000);
    const fill = new Crukx({ dbPath });
    for (let i = 0; i < 40; i++)
      await fill.workflow("wf", { runId: `r${i}` }, (ctx) =>
        ctx.step("s", {}, async () => big),
      );
    fill.close();
    const before = fileBytes(dbPath);
    const cap = Math.floor(before * 0.5);
    const c = new Crukx({ dbPath, maxSizeBytes: cap });
    await completeRun(c, "next");
    const kept = [];
    for (let i = 0; i < 40; i++)
      if (await c.getRun("wf", `r${i}`)) kept.push(i);
    // Oldest first, and only as many as needed: about half remain.
    expect(kept.length).toBeGreaterThan(10);
    expect(kept.length).toBeLessThan(25);
    expect(kept[0]).toBe(40 - kept.length);
    // Compaction gave the space back: the files shrank below the cap (plus one run's slack).
    c.close();
    expect(fileBytes(dbPath)).toBeLessThan(cap + 100_000);
  });

  it("idempotency keys outlive their purged runs, so effects are not repeated", async () => {
    const dbPath = tmpDb();
    let charges = 0;
    const charge = (c: Crukx, runId: string) =>
      c.workflow("wf", { runId }, (ctx) =>
        ctx.step(
          "charge",
          { idempotencyKey: "order-1" },
          async () => ++charges,
        ),
      );
    await charge(new Crukx({ dbPath }), "r1");
    const db = new DatabaseSync(dbPath);
    db.exec("UPDATE runs SET updated_at = 0");
    db.close();
    const c = new Crukx({ dbPath, retentionDays: 1 });
    expect(await charge(c, "r1")).toBe(1);
    expect(charges).toBe(1);
  });
});
