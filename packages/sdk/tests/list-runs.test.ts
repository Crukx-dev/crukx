import { PGlite } from "@electric-sql/pglite";
import pg from "pg";
import { afterAll, describe, expect, it } from "vitest";
import {
  Crukx,
  type PostgresClient,
  PostgresStore,
  SqliteStore,
  type Store,
} from "../src/index.js";

const url = process.env.CRUKX_TEST_POSTGRES;
const pool = url ? new pg.Pool({ connectionString: url, max: 4 }) : undefined;
afterAll(async () => {
  await pool?.end();
});

async function postgres(): Promise<Store> {
  const client = (pool ?? new PGlite()) as PostgresClient;
  const store = new PostgresStore(client);
  await store.migrate();
  // Its own tenant per test run, so a shared server's other rows never match.
  return store;
}

const stores: [string, () => Promise<Store>][] = [
  ["SqliteStore", async () => new SqliteStore(":memory:")],
  ["PostgresStore", postgres],
];

describe.each(stores)("listRuns on %s", (_, make) => {
  it("lists this tenant's runs newest first, filtered and limited", async () => {
    const store = await make();
    const tenant = `t-${Math.random().toString(36).slice(2)}`;
    const c = new Crukx({ store, tenant });
    const other = new Crukx({ store, tenant: `${tenant}-other` });
    const tick = () => new Promise((r) => setTimeout(r, 5));
    await c.workflow("a", { runId: "r1" }, async () => 1);
    await tick();
    await c
      .workflow("a", { runId: "r2", version: "2" }, async () => {
        throw new Error("x");
      })
      .catch(() => {});
    await tick();
    await c.workflow("b", { runId: "r1" }, async () => 1);
    await other.workflow("a", { runId: "r1" }, async () => 1);

    const ids = async (f = {}) =>
      (await c.listRuns(f)).map((r) => `${r.workflow}/${r.runId}/${r.version}`);
    expect(await ids()).toEqual(["b/r1/0", "a/r2/2", "a/r1/0"]);
    expect(await ids({ workflow: "a" })).toEqual(["a/r2/2", "a/r1/0"]);
    expect(await ids({ runId: "r1" })).toEqual(["b/r1/0", "a/r1/0"]);
    expect(await ids({ status: "failed" })).toEqual(["a/r2/2"]);
    expect(await ids({ version: "2", runId: "r2", workflow: "a" })).toEqual([
      "a/r2/2",
    ]);
    expect(await ids({ limit: 1 })).toEqual(["b/r1/0"]);
    await expect(c.listRuns({ limit: 0 })).rejects.toThrow(/limit/);
    expect((await c.listRuns({ runId: "nope" })).length).toBe(0);
    if (!url || store instanceof SqliteStore) store.close();
  });
});

it("listRuns needs a store that can list", async () => {
  const sqlite = new SqliteStore(":memory:");
  const store = new Proxy(sqlite, {
    get: (t, p) => (p === "listRuns" ? undefined : Reflect.get(t, p, t)),
  }) as Store;
  await expect(new Crukx({ store }).listRuns()).rejects.toThrow(
    /cannot list runs/,
  );
  sqlite.close();
});
