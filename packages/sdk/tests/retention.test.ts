import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";
import { Crukx } from "../src/index.js";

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
    // 0 bytes means any non-empty db is over the cap: evict oldest completed run each start.
    const c = new Crukx({ dbPath, maxSizeBytes: 0 });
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
