import { PostgresStore } from "@crukxdev/sdk";
import { neon } from "@neondatabase/serverless";

/**
 * Store limited to one visitor. Every statement runs in a transaction that first sets
 * `crukx.tenant`, and row-level security (scripts/db-setup.mjs) hides all other rows.
 * Neon's HTTP driver keeps no connection open, so there is none to leak.
 */
export function tenantStore(url: string, tenant: string) {
  const sql = neon(url);
  return new PostgresStore({
    query: async (text, params = []) => {
      const [, rows] = await sql.transaction([
        sql`SELECT set_config('crukx.tenant', ${tenant}, true)`,
        sql.query(text, params),
      ]);
      return rows as Record<string, unknown>[];
    },
  });
}

/** Model calls by everyone in the last 24 hours: the basis of the spending limit. */
export async function stepsToday(url: string) {
  const [row] = await neon(url)`SELECT crukx_studio_steps_today() AS n`;
  return Number(row?.n);
}

/** Deletes runs nobody has touched for 48 hours. */
export async function purgeOldRuns(url: string) {
  await neon(url)`SELECT crukx_studio_purge()`;
}
