/**
 * Mid-step crashes: real processes SIGKILLed inside a step, after it was recorded as started and
 * before its result was committed. Each resume must execute what did not commit, reuse what did,
 * and never repeat an effect it cannot prove did not happen.
 */
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import { Crukx, PostgresStore } from "../../src/index.js";

const fixture = join(import.meta.dirname, "..", "fixtures", "chaos.mjs");
const url = process.env.CRUKX_TEST_POSTGRES;
/** Random crash sequences per store. Releases run many more (see .github/workflows/resilience.yml). */
const ITERATIONS = Number(process.env.CRUKX_CHAOS_ITERATIONS ?? 6);
const pool = url ? new pg.Pool({ connectionString: url, max: 2 }) : undefined;
afterAll(async () => {
  await pool?.end();
});

const POINTS = [
  "a:start",
  "a:end",
  "charge:before",
  "charge:after",
  "b:end",
  "finish",
];

interface Target {
  db: string;
  /** Make a dead process's run available, as its lease expiring would. */
  afterKill(): Promise<void>;
  report(): Promise<Awaited<ReturnType<Crukx["getRun"]>>>;
}

function sqlite(dir: string): Target {
  const db = join(dir, "state.db");
  return {
    db,
    // SQLite takes over at once from a dead process on the same machine: nothing to do.
    afterKill: async () => {},
    report: async () => {
      const c = new Crukx({ dbPath: db });
      try {
        return await c.getRun("chaos", "r");
      } finally {
        c.close();
      }
    },
  };
}

async function postgres(): Promise<Target> {
  const client = pool as pg.Pool;
  await new PostgresStore(client).migrate();
  for (const t of ["crukx_runs", "crukx_steps", "crukx_events"])
    await client.query(`DELETE FROM ${t} WHERE workflow = 'chaos'`);
  return {
    db: url as string,
    // PostgresStore waits for the lease (30 s) to expire instead of guessing a process is dead;
    // expire it now rather than wait.
    afterKill: async () => {
      await client.query(
        "UPDATE crukx_runs SET lease_expires = 0 WHERE workflow = 'chaos'",
      );
    },
    report: () =>
      new Crukx({ store: new PostgresStore(client) }).getRun("chaos", "r"),
  };
}

function run(t: Target, dir: string, killAt: string, dedup: boolean) {
  const r = spawnSync(
    process.execPath,
    [fixture, t.db, dir, killAt, String(dedup)],
    {
      encoding: "utf8",
      timeout: 30_000,
    },
  );
  return {
    killed: r.signal === "SIGKILL",
    status: r.status,
    out: r.stdout.trim(),
    err: r.stderr,
  };
}
const lines = (dir: string, file: string) =>
  existsSync(join(dir, file))
    ? readFileSync(join(dir, file), "utf8").trim().split("\n").filter(Boolean)
    : [];
const count = (dir: string, step: string) =>
  lines(dir, "executions.log").filter((l) => l === step).length;
const tmp = () => mkdtempSync(join(tmpdir(), "crukx-chaos-"));

describe("mid-step crash (SQLite, real processes)", () => {
  it.each(["a:start", "a:end"])(
    "killed at %s: the step is recorded as started, not committed, and executes again",
    async (point) => {
      const dir = tmp();
      const t = sqlite(dir);
      expect(run(t, dir, point, false).killed).toBe(true);
      const crashed = await t.report();
      expect(crashed?.run.status).toBe("running");
      expect(crashed?.steps).toMatchObject([
        { name: "a", status: "running", output: null, attempts: 1 },
      ]);

      const done = run(t, dir, "none", false);
      expect(done.status).toBe(0);
      expect(done.out).toMatch(/^A\+ch_[0-9a-f]{6}\+B$/);
      expect(
        (await t.report())?.steps.map((s) => [s.name, s.status, s.attempts]),
      ).toEqual([
        ["a", "completed", 2],
        ["charge", "completed", 1],
        ["b", "completed", 1],
      ]);
      expect(count(dir, "a")).toBe(2);
    },
  );

  it("an effect interrupted before or after the provider call is never repeated", () => {
    for (const point of ["charge:before", "charge:after"]) {
      const dir = tmp();
      const t = sqlite(dir);
      expect(run(t, dir, point, false).killed).toBe(true);
      // Crukx cannot know whether the charge happened, so it refuses, every time.
      for (let i = 0; i < 2; i++)
        expect(run(t, dir, "none", false)).toMatchObject({
          status: 3,
          out: "SIDE_EFFECT_UNCERTAIN",
        });
      expect(count(dir, "charge")).toBe(1);
      expect(lines(dir, "effects.log").length).toBe(
        point === "charge:after" ? 1 : 0,
      );
      expect(count(dir, "b")).toBe(0);
    }
  });

  it("with externalDedup, the retry reuses the key: one charge", () => {
    const dir = tmp();
    const t = sqlite(dir);
    expect(run(t, dir, "charge:after", true).killed).toBe(true);
    expect(run(t, dir, "none", true).status).toBe(0);
    expect(count(dir, "charge")).toBe(2);
    expect(lines(dir, "effects.log").length).toBe(1);
  });
});

const stores: [string, () => Promise<Target>, boolean][] = [
  ["SQLite", async () => sqlite(tmp()), true],
  ["Postgres", postgres, Boolean(url)],
];

describe.each(stores)(
  "chaos: random crash sequences on %s",
  (_, make, enabled) => {
    it.skipIf(!enabled).each([true, false])(
      "externalDedup=%s: every step's work commits once, no effect is repeated",
      async (dedup) => {
        for (let i = 0; i < ITERATIONS; i++) {
          const dir = tmp();
          const t = await make();
          const kills: string[] = [];
          const plan = Array.from(
            { length: 1 + Math.floor(Math.random() * 3) },
            () => POINTS[Math.floor(Math.random() * POINTS.length)] as string,
          );
          let last = {
            killed: false,
            status: 0 as number | null,
            out: "",
            err: "",
          };
          for (const point of [...plan, "none"]) {
            last = run(t, dir, point, dedup);
            if (last.killed) {
              kills.push(point);
              await t.afterKill();
            } else if (last.status !== 3) expect(last.status, last.err).toBe(0);
          }
          const killedIn = (step: string) =>
            kills.filter((k) => k.startsWith(`${step}:`)).length;
          const context = `plan ${plan.join(",")}; kills ${kills.join(",")}`;
          const effects = lines(dir, "effects.log").length;
          expect(effects, context).toBeLessThanOrEqual(1);
          expect(count(dir, "a"), context).toBe(1 + killedIn("a"));
          if (!dedup && killedIn("charge") > 0) {
            // Uncertain effect: never executed again, and the run stops there.
            expect(
              [last.status, count(dir, "charge"), count(dir, "b")],
              context,
            ).toEqual([3, 1, 0]);
            continue;
          }
          expect(last.status, context).toBe(0);
          expect(last.out, context).toMatch(/^A\+ch_[0-9a-f]{6}\+B$/);
          expect(effects, context).toBe(1);
          expect(count(dir, "charge"), context).toBe(1 + killedIn("charge"));
          expect(count(dir, "b"), context).toBe(1 + killedIn("b"));
          const report = await t.report();
          expect(report?.run.status, context).toBe("completed");
        }
      },
      120_000,
    );
  },
);
