import { InvalidArgumentError } from "./errors.js";
import { PostgresStore } from "./postgres.js";

export interface PostgresStoreOptions {
  /** Most connections the pool opens. Default 10. On serverless use a small number, or a pooler URL. */
  max?: number;
  /** Called when an idle pooled connection fails (database restart, idle timeout). Default: logged. */
  onPoolError?: (error: Error) => void;
}

/**
 * A PostgresStore on a `pg` connection pool made from `connectionString`. Needs the `pg`
 * package (`npm install pg`); it is loaded only by this entry point, so `@crukxdev/sdk` itself
 * stays dependency-free and bundlers never look for `pg` unless you import this. Run
 * `store.migrate()` once per deploy; `store.close()` ends the pool.
 *
 * ```ts
 * import { Crukx } from "@crukxdev/sdk";
 * import { postgresStore } from "@crukxdev/sdk/pg";
 *
 * const store = await postgresStore(process.env.DATABASE_URL!, { max: 10 });
 * await store.migrate();
 * const crukx = new Crukx({ store });
 * ```
 */
export async function postgresStore(
  connectionString: string,
  options: PostgresStoreOptions = {},
): Promise<PostgresStore> {
  if (typeof connectionString !== "string" || connectionString === "")
    throw new InvalidArgumentError(
      "connectionString must be a non-empty string",
    );
  const max = options.max ?? 10;
  if (!Number.isInteger(max) || max < 1)
    throw new InvalidArgumentError("max must be a positive integer");
  let pg: typeof import("pg");
  try {
    pg = await import("pg");
  } catch (e) {
    if ((e as { code?: string }).code !== "ERR_MODULE_NOT_FOUND") throw e;
    throw new Error(
      "postgresStore needs the `pg` package: npm install pg (or pass your own client to PostgresStore)",
    );
  }
  const Pool =
    pg.Pool ?? (pg as unknown as { default: typeof pg }).default.Pool;
  const pool = new Pool({ connectionString, max });
  // Without a listener, a pooled connection that fails while idle (Neon scaling to zero, a
  // database restart) emits an unhandled 'error' event and kills the process.
  const onPoolError =
    options.onPoolError ??
    ((e: Error) =>
      console.error("[crukx] idle Postgres connection failed:", e.message));
  pool.on("error", (e) => onPoolError(e));
  return new PostgresStore(pool, {
    onClose: () => {
      pool.end().catch((e: unknown) => {
        console.error("[crukx] ending the Postgres pool failed:", e);
      });
    },
  });
}
