import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import {
  Crukx,
  InvalidArgumentError,
  type PostgresClient,
  PostgresStore,
  RunInProgressError,
  SqliteStore,
  type Store,
  canonicalize,
} from "../../src/index.js";

// Same convention as postgres.test.ts: CRUKX_TEST_POSTGRES must be disposable, its crukx_ tables
// are truncated. The files share that server, so they run one after another (vitest.config.ts).
const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 10 }) : undefined;
const lite = url ? undefined : new PGlite();
const pgStore = new PostgresStore((pool ?? lite) as PostgresClient);
beforeAll(async () => {
  await pgStore.migrate();
  // Runs left by an earlier session would be reused instead of executed.
  for (const table of ["crukx_runs", "crukx_steps", "crukx_events"])
    await ((pool ?? lite) as PostgresClient).query(`TRUNCATE ${table}`);
}, 60_000);
afterAll(async () => {
  await pool?.end();
  await lite?.close();
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});

const tmp = () => mkdtempSync(join(tmpdir(), "crukx-"));

/** Deterministic pseudo-random numbers, so a failure can be reproduced from its seed. */
function random(seed: number) {
  let s = seed;
  return () => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

const STRINGS = [
  "",
  "plain",
  'quotes " and \\ slashes',
  "line\nbreak\ttab\0nul",
  "العربية বাংলা 日本語",
  "emoji 👩‍👩‍👧 🚀",
  "\ud800 lone surrogate",
  "$1 '; DROP TABLE crukx_runs; --",
  "__proto__",
  "constructor",
];
function randomJson(r: () => number, depth = 0): unknown {
  const pick = <T>(xs: T[]) => xs[Math.floor(r() * xs.length)] as T;
  const kind = Math.floor(r() * (depth > 3 ? 4 : 6));
  if (kind === 0) return null;
  if (kind === 1) return r() < 0.5;
  if (kind === 2) return pick([0, -1, 1.5, 1e300, 5e-324, 2 ** 53, r()]);
  if (kind === 3) return pick(STRINGS);
  const n = Math.floor(r() * 4);
  if (kind === 4)
    return Array.from({ length: n }, () => randomJson(r, depth + 1));
  return Object.fromEntries(
    Array.from({ length: n }, () => [pick(STRINGS), randomJson(r, depth + 1)]),
  );
}

describe("canonicalize (500 random values)", () => {
  it("round-trips exactly and does not depend on key order", () => {
    for (let seed = 0; seed < 500; seed++) {
      const value = randomJson(random(seed));
      const text = canonicalize(value);
      expect(JSON.parse(text), `seed ${seed}`).toEqual(value);
      const reversed = (v: unknown): unknown =>
        Array.isArray(v)
          ? v.map(reversed)
          : v && typeof v === "object"
            ? Object.fromEntries(
                Object.entries(v)
                  .reverse()
                  .map(([k, x]) => [k, reversed(x)]),
              )
            : v;
      expect(canonicalize(reversed(value)), `seed ${seed}`).toBe(text);
    }
  });
});

describe.each<[string, () => Store]>([
  ["SqliteStore", () => new SqliteStore(join(tmp(), "state.db"))],
  ["PostgresStore", () => pgStore],
])("%s", (label, open) => {
  const name = (s: string) => `${label}-${s}`;

  it("returns awkward values unchanged, fresh and reused", async () => {
    const crukx = new Crukx({ store: open(), tenant: "tenant '☃" });
    for (let seed = 0; seed < 40; seed++) {
      const value = randomJson(random(seed));
      let calls = 0;
      const run = () =>
        crukx.workflow(name("values"), { runId: `run ${seed} ✓` }, (ctx) =>
          ctx.step("step 'x' ☃", { input: value }, async () => {
            calls++;
            return value;
          }),
        );
      expect(await run(), `seed ${seed}`).toEqual(value);
      expect(await run(), `seed ${seed}`).toEqual(value);
      expect(calls).toBe(1);
    }
  });

  it("stores a 5 MB result intact", async () => {
    const crukx = new Crukx({ store: open() });
    const big = "x✓".repeat(1_250_000);
    const run = () =>
      crukx.workflow(name("big"), { runId: "r" }, (ctx) =>
        ctx.step("a", {}, async () => big),
      );
    expect((await run()) === big).toBe(true);
    expect((await run()) === big).toBe(true);
  });

  it("failures at random points: every step succeeds exactly once", async () => {
    const crukx = new Crukx({ store: open() });
    for (let seed = 0; seed < 25; seed++) {
      const r = random(seed);
      const size = 1 + Math.floor(r() * 6);
      const succeeded: number[] = [];
      const run = () =>
        crukx.workflow(name("random"), { runId: `r${seed}` }, async (ctx) => {
          let acc = 0;
          for (let i = 0; i < size; i++) {
            acc = await ctx.step(`s${i}`, { input: acc }, async () => {
              if (r() < 0.4) throw new Error("flaky");
              succeeded.push(i);
              return acc + i;
            });
            if (r() < 0.1) throw new Error("flaky between steps");
          }
          return acc;
        });
      let result: number | undefined;
      for (let tries = 0; result === undefined && tries < 500; tries++) {
        result = await run().catch((e: Error) => {
          expect(e.message).toContain("flaky");
          return undefined;
        });
      }
      expect(result, `seed ${seed}`).toBe((size * (size - 1)) / 2);
      expect(succeeded, `seed ${seed}`).toEqual(
        Array.from({ length: size }, (_, i) => i),
      );
    }
  });

  it("a step that times out is recorded as failed and runs again", async () => {
    const crukx = new Crukx({ store: open() });
    const run = (ms: number) =>
      crukx.workflow(name("timeout"), { runId: "r" }, (ctx) =>
        ctx.step("slow", {}, async (s) => {
          const signal = AbortSignal.timeout(ms);
          if (s.attempt === 1)
            await new Promise((_, no) => {
              signal.addEventListener("abort", () => no(signal.reason));
            });
          return s.attempt;
        }),
      );
    await expect(run(20)).rejects.toThrow(/timeout/);
    const report = await crukx.getRun(name("timeout"), "r");
    expect(report?.run.status).toBe("failed");
    expect(report?.steps[0]?.status).toBe("failed");
    expect(await run(1000)).toBe(2);
  });

  it("when one parallel step fails, the others' finished work is kept", async () => {
    const crukx = new Crukx({ store: open() });
    const calls: string[] = [];
    let broken = true;
    const run = () =>
      crukx.workflow(name("parallel"), { runId: "r" }, async (ctx) => {
        const good = ctx.step("good", {}, async () => {
          calls.push("good");
          return 1;
        });
        const bad = ctx.step("bad", {}, async () => {
          calls.push("bad");
          await good;
          if (broken) throw new Error("no");
          return 2;
        });
        return Promise.all([good, bad]);
      });
    await expect(run()).rejects.toThrow("no");
    broken = false;
    expect(await run()).toEqual([1, 2]);
    expect(calls).toEqual(["good", "bad", "bad"]);
  });
});

describe("leases", () => {
  it("a step longer than the 30 s lease keeps its run", async () => {
    vi.useFakeTimers();
    const dbPath = join(tmp(), "state.db");
    // Another host's store: it cannot see our process, so only the lease protects the run.
    const other = new SqliteStore(dbPath);
    const crukx = new Crukx({ dbPath });
    const key = {
      tenant: "default",
      workflow: "wf",
      version: "0",
      runId: "r",
    };
    const running = crukx.workflow("wf", { runId: "r" }, (ctx) =>
      ctx.step("slow", {}, async () => {
        await new Promise((r) => setTimeout(r, 5 * 60_000));
        return "done";
      }),
    );
    for (let t = 0; t < 290; t += 5) {
      await vi.advanceTimersByTimeAsync(5_000);
      await expect(
        other.acquireRun(key, "other:1:x", 30_000, () => false),
      ).rejects.toThrow(RunInProgressError);
    }
    await vi.advanceTimersByTimeAsync(20_000);
    expect(await running).toBe("done");
    // No timer is left behind to keep the finished run locked.
    expect(vi.getTimerCount()).toBe(0);
    await other.acquireRun(key, "other:1:x", 30_000, () => false);
  });
});

describe("configuration", () => {
  it("CRUKX_DB sets the default database", async () => {
    const dbPath = join(tmp(), "nested", "dir", "state.db");
    vi.stubEnv("CRUKX_DB", dbPath);
    const a = new Crukx();
    await a.workflow("wf", { runId: "r" }, async () => 1);
    a.close();
    const b = new Crukx({ dbPath });
    expect((await b.getRun("wf", "r"))?.run.status).toBe("completed");
    b.close();
  });

  it("rejects an empty forkFrom, an empty step name and a missing function", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const invalid = (p: Promise<unknown>) =>
      expect(p).rejects.toThrow(InvalidArgumentError);
    await invalid(
      c.workflow("wf", { runId: "a", forkFrom: "" }, async () => 1),
    );
    await invalid(
      c.workflow("wf", { runId: "b" }, (x) => x.step("", {}, async () => 1)),
    );
    await invalid(
      c.workflow("wf", { runId: "c" }, (x) =>
        x.step("s", {}, undefined as never),
      ),
    );
  });

  it("forking from a run that does not exist executes everything", async () => {
    const c = new Crukx({ dbPath: ":memory:" });
    const out = await c.workflow(
      "wf",
      { runId: "r", forkFrom: "missing" },
      (ctx) => ctx.step("s", {}, async () => "fresh"),
    );
    expect(out).toBe("fresh");
    expect(await c.getRun("wf", "missing")).toBeUndefined();
  });
});

describe("many real processes executing the same run", () => {
  const fixture = join(import.meta.dirname, "..", "fixtures", "worker.mjs");
  async function race(db: string, processes: number) {
    const counts = join(tmp(), "counts");
    const startAt = String(Date.now() + 1500);
    const results = await Promise.all(
      Array.from({ length: processes }, () => {
        const p = spawn(process.execPath, [fixture, db, counts, startAt]);
        let out = "";
        p.stdout.on("data", (d) => {
          out += d;
        });
        // Node 22 warns on stderr that SQLite is experimental; only a failed exit matters.
        let err = "";
        p.stderr.on("data", (d) => {
          err += d;
        });
        return new Promise<string>((r) =>
          p.on("close", (code) =>
            r(code === 0 ? out.trim() : `exit ${code}: ${err}`),
          ),
        );
      }),
    );
    expect(results).toEqual(Array(processes).fill("ab"));
    // Every process got the result; each step really ran once.
    expect(readFileSync(counts, "utf8").trim().split("\n")).toEqual(["a", "b"]);
  }

  it("SQLite: fresh database, opened by all of them at once", async () => {
    for (let i = 0; i < 3; i++) await race(join(tmp(), "state.db"), 10);
  }, 90_000);

  it.skipIf(!url)(
    "Postgres",
    async () => {
      await race(url as string, 10);
    },
    60_000,
  );
});
