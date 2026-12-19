/**
 * Concurrent resume of one runId: many executions resume the same failed run at the same moment.
 * Exactly one holds it at a time; every one ends with the same result; finished steps are never
 * repeated and each remaining step executes exactly once in total.
 */
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import { Crukx, PostgresStore, RunInProgressError } from "../../src/index.js";

const fixture = join(
  import.meta.dirname,
  "..",
  "fixtures",
  "resume-worker.mjs",
);
const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 2 }) : undefined;
afterAll(async () => {
  await pool?.end();
});
const tmp = () => mkdtempSync(join(tmpdir(), "crukx-resume-"));

function start(db: string, counts: string, startAt: number, mode: string) {
  const p = spawn(process.execPath, [
    fixture,
    db,
    counts,
    String(startAt),
    mode,
  ]);
  let out = "";
  let err = "";
  p.stdout.on("data", (d) => {
    out += d;
  });
  // Node 22 warns on stderr that SQLite is experimental; only a failed exit matters.
  p.stderr.on("data", (d) => {
    err += d;
  });
  return new Promise<string>((r) =>
    p.on("close", (code) =>
      r(code === 0 ? out.trim() : `exit ${code}: ${err}`),
    ),
  );
}

async function concurrentResume(db: string, processes: number) {
  const counts = join(tmp(), "counts");
  expect(await start(db, counts, 0, "fail")).toBe("c failed");
  const startAt = Date.now() + 1500;
  const results = await Promise.all(
    Array.from({ length: processes }, () =>
      start(db, counts, startAt, "resume"),
    ),
  );
  expect(results).toEqual(Array(processes).fill("abcd"));
  // a and b were finished before: never again. c (failed) and d: exactly once in total.
  expect(readFileSync(counts, "utf8").trim().split("\n")).toEqual([
    "a",
    "b",
    "c",
    "c",
    "d",
  ]);
}

describe("concurrent resume of the same runId", () => {
  it("SQLite: 10 processes resume one failed run at once", async () => {
    for (let i = 0; i < 2; i++)
      await concurrentResume(join(tmp(), "state.db"), 10);
  }, 90_000);

  it.skipIf(!url)(
    "Postgres: 10 processes resume one failed run at once",
    async () => {
      const client = pool as pg.Pool;
      await new PostgresStore(client).migrate();
      for (const t of ["crukx_runs", "crukx_steps", "crukx_events"])
        await client.query(`DELETE FROM ${t} WHERE workflow = 'resumed'`);
      await concurrentResume(url as string, 10);
    },
    90_000,
  );

  it("in one process: of 20 simultaneous resumes, one runs and the rest are refused", async () => {
    const dbPath = join(tmp(), "state.db");
    const executed: string[] = [];
    const wf = (c: Crukx, fail: boolean) =>
      c.workflow("wf", { runId: "r" }, async (ctx) => {
        await ctx.step("a", {}, () => executed.push("a"));
        return ctx.step("b", {}, async () => {
          executed.push("b");
          if (fail) throw new Error("b failed");
          await new Promise((r) => setTimeout(r, 50));
          return "done";
        });
      });
    await wf(new Crukx({ dbPath }), true).catch(() => {});
    const outcomes = await Promise.allSettled(
      Array.from({ length: 20 }, () => wf(new Crukx({ dbPath }), false)),
    );
    const won = outcomes.filter((o) => o.status === "fulfilled");
    const refused = outcomes.filter(
      (o) => o.status === "rejected" && o.reason instanceof RunInProgressError,
    );
    expect([won.length, refused.length]).toEqual([1, 19]);
    expect(executed).toEqual(["a", "b", "b"]);
  });
});
