import { PostgresStore } from "@crukxdev/sdk";
import { neon } from "@neondatabase/serverless";
import type { Limited } from "./limits";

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

/**
 * Counts one use against today's limits (UTC), for this visitor and for everyone.
 * Returns whose limit is used up, or null if the use is allowed.
 */
export async function take(
  url: string,
  kind: "call" | "request",
  who: string,
  limits: { visitor: number; everyone: number },
): Promise<Limited | null> {
  const [row] = await neon(url)`
    SELECT crukx_studio_take(${kind}, ${who}, ${limits.visitor}::int, ${limits.everyone}::int) AS limited`;
  return row?.limited as Limited | null;
}

/** Deletes runs nobody has touched for 48 hours. */
export async function purgeOldRuns(url: string) {
  await neon(url)`SELECT crukx_studio_purge()`;
}
