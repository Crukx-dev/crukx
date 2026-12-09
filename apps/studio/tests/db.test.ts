import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { Crukx } from "@crukxdev/sdk";
import { neon } from "@neondatabase/serverless";
import { describe, expect, it } from "vitest";
import { purgeOldRuns, stepsToday, tenantStore } from "../lib/db";

// Runs against the real Studio database as the restricted role, under random tenants.
const env = existsSync(".env.local") ? readFileSync(".env.local", "utf8") : "";
const url =
  process.env.STUDIO_TEST_DATABASE_URL ??
  /^DATABASE_URL="?([^"\r\n]+)/m.exec(env)?.[1] ??
  "";

describe.skipIf(!url)("database isolation", { timeout: 60_000 }, () => {
  const sql = neon(url || "postgres://u:p@localhost/x");
  const alice = `test-${randomUUID()}`;
  const bob = `test-${randomUUID()}`;
  const run = (tenant: string, secret: string) =>
    new Crukx({ store: tenantStore(url, tenant), tenant }).workflow(
      "isolation",
      { runId: "same-id" },
      (ctx) => ctx.step("s", {}, async () => secret),
    );

  it("keeps two visitors with the same run id apart", async () => {
    expect(await run(alice, "alice")).toBe("alice");
    expect(await run(bob, "bob")).toBe("bob");
    expect(await run(alice, "changed")).toBe("alice");
  });

  it("hides other visitors' rows even when the application asks for them", async () => {
    // A bug in the app: the connection belongs to Bob, the query asks for Alice.
    const key = {
      tenant: alice,
      workflow: "isolation",
      version: "0",
      runId: "same-id",
    };
    const asBob = tenantStore(url, bob);
    expect(await asBob.getRun(key)).toBeUndefined();
    expect(await asBob.listSteps(key)).toEqual([]);
    expect(await asBob.listEvents(key)).toEqual([]);
    await expect(
      asBob.acquireRun({ ...key, runId: "new" }, "o", 1000),
    ).rejects.toThrow(/row-level security/);
  });

  it("shows nothing when no visitor is set", async () => {
    expect(await sql`SELECT * FROM crukx_runs`).toEqual([]);
    expect(await sql`SELECT * FROM crukx_steps`).toEqual([]);
    expect(await sql`SELECT * FROM crukx_events`).toEqual([]);
  });

  it.each([
    "DELETE FROM crukx_runs",
    "DELETE FROM crukx_events",
    "UPDATE crukx_events SET body = ''",
    "TRUNCATE crukx_steps",
    "DROP TABLE crukx_runs",
    "ALTER TABLE crukx_runs DISABLE ROW LEVEL SECURITY",
    "DROP POLICY crukx_tenant ON crukx_runs",
    "SELECT * FROM crukx_schema",
    "CREATE TABLE public.mine (id int)",
    "CREATE ROLE mine",
    "SET ROLE neondb_owner",
    'SELECT * FROM neon_auth."user"',
    "SELECT passwd FROM pg_shadow",
  ])("is refused: %s", async (statement) => {
    await expect(sql.query(statement)).rejects.toThrow(
      /permission denied|must be owner/,
    );
  });

  it("exposes only a count and a purge across visitors", async () => {
    expect(await stepsToday(url)).toBeGreaterThanOrEqual(2);
    await purgeOldRuns(url);
    expect(await run(alice, "changed")).toBe("alice");
  });
});
