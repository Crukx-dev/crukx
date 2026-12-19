/**
 * Storage corruption: a damaged state file or row must never come back as a valid result.
 * Every stored output is checked against its hash (IntegrityError); a damaged file fails loudly
 * and is never overwritten; damaged telemetry (usage, events) never blocks a resume.
 */
import {
  mkdtempSync,
  readFileSync,
  statSync,
  truncateSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import {
  Crukx,
  IntegrityError,
  type PostgresClient,
  PostgresStore,
  type Store,
} from "../../src/index.js";

const MARKER = "CRUKX-MARKER-";
const BIG = MARKER + "x".repeat(20_000);
const tmp = () => mkdtempSync(join(tmpdir(), "crukx-corrupt-"));

async function record(dbPath: string) {
  const c = new Crukx({ dbPath });
  await c
    .workflow("wf", { runId: "r" }, async (ctx) => {
      await ctx.step("big", { input: 1 }, () => BIG);
      await ctx.step("fail", {}, () => {
        throw new Error("stop here");
      });
    })
    .catch(() => {});
  c.close(); // checkpoints the WAL into the main file
}
let executions = 0;
const resume = (dbPath: string) =>
  new Crukx({ dbPath }).workflow("wf", { runId: "r" }, async (ctx) => {
    const big = await ctx.step("big", { input: 1 }, () => {
      executions++;
      return BIG;
    });
    await ctx.step("fail", {}, () => "ok");
    return big;
  });

describe("a damaged SQLite file", () => {
  it("a flipped byte inside a stored output raises IntegrityError, never the damaged value", async () => {
    const dbPath = join(tmp(), "state.db");
    await record(dbPath);
    const bytes = readFileSync(dbPath);
    const at = bytes.indexOf(MARKER);
    expect(at).toBeGreaterThan(0);
    // Bit rot inside the result (within its first page: a long value spans scattered pages).
    bytes[at + MARKER.length + 40] = "y".charCodeAt(0);
    writeFileSync(dbPath, bytes);
    executions = 0;
    for (let i = 0; i < 2; i++)
      await expect(resume(dbPath)).rejects.toThrow(IntegrityError);
    expect(executions).toBe(0);
  });

  it("a destroyed header fails to open, and the file is left exactly as it was", async () => {
    const dbPath = join(tmp(), "state.db");
    await record(dbPath);
    const bytes = readFileSync(dbPath);
    bytes.write("not a database!!", 0);
    writeFileSync(dbPath, bytes);
    expect(() => new Crukx({ dbPath })).toThrow();
    expect(readFileSync(dbPath).equals(bytes)).toBe(true);
  });

  it("a truncated file either fails or resumes correctly; it never returns damaged data", async () => {
    for (const keep of [0.25, 0.5, 0.75]) {
      const dbPath = join(tmp(), "state.db");
      await record(dbPath);
      truncateSync(dbPath, Math.floor(statSync(dbPath).size * keep));
      let result: unknown;
      try {
        result = await resume(dbPath);
      } catch {
        continue; // a loud failure is acceptable
      }
      expect(result).toBe(BIG);
    }
  });
});

const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 2 }) : undefined;
afterAll(async () => {
  await pool?.end();
});

/** A store plus raw SQL access to its tables, to damage rows directly. */
interface Target {
  store: Store;
  sql(text: string): Promise<void>;
  steps: string;
  events: string;
  keys: string;
}
const targets: [string, () => Promise<Target>][] = [
  [
    "SqliteStore",
    async () => {
      const dbPath = join(tmp(), "state.db");
      const raw = new DatabaseSync(dbPath);
      const { SqliteStore } = await import("../../src/index.js");
      return {
        store: new SqliteStore(dbPath),
        sql: async (text) => {
          raw.exec(text);
        },
        steps: "steps",
        events: "events",
        keys: "idempotency_keys",
      };
    },
  ],
  [
    "PostgresStore",
    async () => {
      const client = (pool ?? new PGlite()) as PostgresClient;
      const store = new PostgresStore(client);
      await store.migrate();
      await client.query(
        "TRUNCATE crukx_runs, crukx_steps, crukx_events, crukx_idempotency_keys",
      );
      return {
        store,
        sql: async (text) => {
          await client.query(text);
        },
        steps: "crukx_steps",
        events: "crukx_events",
        keys: "crukx_idempotency_keys",
      };
    },
  ],
];

describe.each(targets)("damaged rows (%s)", (_, make) => {
  const once = (c: Crukx, runId = "r", calls = { n: 0 }) =>
    c.workflow("wf", { runId }, (ctx) =>
      ctx.step("a", { input: 1 }, (s) => {
        calls.n++;
        s.reportUsage({ inputTokens: 5, costUsd: 0.01 });
        return { v: "real" };
      }),
    );

  it.each([
    [
      "a changed output",
      (t: string) => `UPDATE ${t} SET output = '{"value":{"v":"fake"}}'`,
    ],
    [
      "a changed hash",
      (t: string) => `UPDATE ${t} SET output_hash = 'ab${"0".repeat(62)}'`,
    ],
    [
      "a truncated output",
      (t: string) => `UPDATE ${t} SET output = substr(output, 1, 8)`,
    ],
  ])(
    "%s raises IntegrityError and is not re-executed silently",
    async (_, damage) => {
      const t = await make();
      const c = new Crukx({ store: t.store });
      await once(c);
      await t.sql(damage(t.steps));
      const calls = { n: 0 };
      await expect(once(c, "r", calls)).rejects.toThrow(IntegrityError);
      expect(calls.n).toBe(0);
    },
  );

  it("a completed step without its output cannot even be stored", async () => {
    const t = await make();
    await once(new Crukx({ store: t.store }));
    await expect(t.sql(`UPDATE ${t.steps} SET output = NULL`)).rejects.toThrow(
      /check/i,
    );
    await expect(
      t.sql(`UPDATE ${t.steps} SET output_hash = NULL`),
    ).rejects.toThrow(/check/i);
  });

  it("a damaged idempotency-key record is never handed to another run", async () => {
    const t = await make();
    const c = new Crukx({ store: t.store });
    const charge = (runId: string) =>
      c.workflow("pay", { runId }, (ctx) =>
        ctx.step("charge", { input: 1, idempotencyKey: "k" }, () => "ch_real"),
      );
    await charge("r1");
    await t.sql(`UPDATE ${t.keys} SET output = '{"value":"ch_fake"}'`);
    await expect(charge("r2")).rejects.toThrow(IntegrityError);
  });

  it("damaged usage and events never block a resume or a report", async () => {
    const t = await make();
    const c = new Crukx({ store: t.store });
    await once(c);
    await t.sql(`UPDATE ${t.steps} SET usage = '{not json'`);
    await t.sql(
      `UPDATE ${t.events} SET body = 'garbage' WHERE type = 'run.started'`,
    );
    const calls = { n: 0 };
    expect(await once(c, "r", calls)).toEqual({ v: "real" });
    expect(calls.n).toBe(0);
    const report = await c.getRun("wf", "r");
    expect(report?.steps[0]?.usage).toBeNull();
    // The damaged one is skipped; the resume's own run.started is there.
    expect(report?.events.filter((e) => e.type === "run.started").length).toBe(
      1,
    );
    expect(report?.events.map((e) => e.type)).toContain("step.reused");
  });
});
