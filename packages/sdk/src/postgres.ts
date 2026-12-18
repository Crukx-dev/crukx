import { LeaseLostError, RunInProgressError } from "./errors.js";
import {
  type CrukxEvent,
  type IdempotencyClaim,
  type RunKey,
  type SideEffectPolicy,
  type StepRecord,
  type Store,
  type Usage,
  toCompletedClaim,
  toRun,
  toStep,
} from "./store.js";

type PgRow = Record<string, unknown>;

/**
 * The only thing PostgresStore needs from a driver. Satisfied as is by `pg`'s Pool,
 * `@neondatabase/serverless`'s Pool, and the function returned by its `neon()`.
 * For postgres.js: `{ query: (text, params) => sql.unsafe(text, params) }`.
 */
export interface PostgresClient {
  query(
    text: string,
    params?: unknown[],
  ): PromiseLike<{ rows: PgRow[] } | PgRow[]>;
}

const SCHEMA_VERSION = 3;

/**
 * One DO block, so it is a single atomic statement on every driver (including Neon over HTTP).
 * The advisory lock serialises concurrent deploys. `output`, `usage` and `body` are TEXT, not
 * JSONB: JSONB would reformat the output and break its integrity hash.
 */
const MIGRATION = `
DO $crukx$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('crukx_schema'));
  CREATE TABLE IF NOT EXISTS crukx_schema (version INTEGER PRIMARY KEY);
  CREATE TABLE IF NOT EXISTS crukx_runs (
    tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
    lease_owner TEXT, lease_expires BIGINT,
    created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, error TEXT,
    PRIMARY KEY (tenant, workflow, version, run_id)
  );
  CREATE TABLE IF NOT EXISTS crukx_steps (
    tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
    name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
    input_hash TEXT NOT NULL, side_effect TEXT,
    output TEXT, output_hash TEXT, error TEXT,
    attempts INTEGER NOT NULL, duration_ms BIGINT, usage TEXT,
    started_at BIGINT NOT NULL, finished_at BIGINT,
    PRIMARY KEY (tenant, workflow, version, run_id, name),
    CHECK (status <> 'completed' OR (output IS NOT NULL AND output_hash IS NOT NULL))
  );
  CREATE TABLE IF NOT EXISTS crukx_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
    type TEXT NOT NULL, at BIGINT NOT NULL, body TEXT NOT NULL
  );
  CREATE INDEX IF NOT EXISTS crukx_events_run ON crukx_events (tenant, workflow, version, run_id, id);
  CREATE TABLE IF NOT EXISTS crukx_idempotency_keys (
    tenant TEXT NOT NULL, key TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running','completed')),
    owner TEXT NOT NULL,
    workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL, step TEXT NOT NULL,
    output TEXT, output_hash TEXT, duration_ms BIGINT, usage TEXT,
    attempts INTEGER NOT NULL, started_at BIGINT NOT NULL, finished_at BIGINT,
    PRIMARY KEY (tenant, key),
    CHECK (status <> 'completed' OR (output IS NOT NULL AND output_hash IS NOT NULL))
  );
  ALTER TABLE crukx_steps
    ADD COLUMN IF NOT EXISTS fatal BOOLEAN NOT NULL DEFAULT FALSE;
  INSERT INTO crukx_schema (version) VALUES (${SCHEMA_VERSION}) ON CONFLICT DO NOTHING;
END
$crukx$`;

/** Database clock in ms: lease expiry must not depend on the clocks of different machines. */
const NOW = "(extract(epoch FROM clock_timestamp()) * 1000)::bigint";
/** The run key is always $1..$4, and the lease owner, where used, $5. */
const KEY = "tenant = $1 AND workflow = $2 AND version = $3 AND run_id = $4";
/**
 * Fence. Locks the run row, so a takeover either happened before (no row, nothing is written)
 * or waits until this statement commits.
 */
const LEASE = `WITH lease AS (SELECT 1 FROM crukx_runs WHERE ${KEY} AND lease_owner = $5 FOR SHARE)`;

/**
 * True while the execution that holds idempotency key row `i` still holds its run's lease.
 * When that run is taken over or finished, its lease owner changes and the holder is dead.
 */
const HOLDER_LIVE = `EXISTS (SELECT 1 FROM crukx_runs r
  WHERE r.tenant = i.tenant AND r.workflow = i.workflow AND r.version = i.version
    AND r.run_id = i.run_id AND r.lease_owner = i.owner AND r.lease_expires > ${NOW})`;
/**
 * Delete the completed runs `select` picks, with their steps and events, in one statement.
 * `status = 'completed'` is checked again on the locked row. Returns one row per deleted run.
 */
const DELETE_RUNS = (select: string) => `
  WITH picked AS (${select}),
  r AS (
    DELETE FROM crukx_runs x USING picked p
    WHERE x.tenant = p.tenant AND x.workflow = p.workflow AND x.version = p.version
      AND x.run_id = p.run_id AND x.status = 'completed'
    RETURNING x.tenant, x.workflow, x.version, x.run_id
  ),
  s AS (
    DELETE FROM crukx_steps x USING r
    WHERE x.tenant = r.tenant AND x.workflow = r.workflow AND x.version = r.version
      AND x.run_id = r.run_id
  ),
  e AS (
    DELETE FROM crukx_events x USING r
    WHERE x.tenant = r.tenant AND x.workflow = r.workflow AND x.version = r.version
      AND x.run_id = r.run_id
  )
  SELECT 1 AS ok FROM r`;
/** How often a claim is retried when the key row changed between the claim and the read. */
const CLAIM_TRIES = 5;

const k = (key: RunKey) => [key.tenant, key.workflow, key.version, key.runId];
const json = (usage: Usage | null) => usage && JSON.stringify(usage);
/** Postgres TEXT cannot hold NUL; error messages come from user code and may contain it. */
const text = (s: string) => s.replaceAll("\0", "");

/**
 * Durable store on Postgres (Neon, Supabase, RDS...) for serverless and multi-machine use.
 * Every operation is a single statement, so it works over HTTP drivers and transaction poolers.
 * Run `migrate()` once per deploy. The caller owns the client: `close()` does not end it.
 */
export class PostgresStore implements Store {
  readonly #client: PostgresClient;
  readonly #onClose?: () => void;

  constructor(client: PostgresClient, options?: { onClose?: () => void }) {
    this.#client = client;
    this.#onClose = options?.onClose;
  }

  async #rows(sql: string, params: unknown[] = []): Promise<PgRow[]> {
    const r = await this.#client.query(sql, params);
    return Array.isArray(r) ? r : r.rows;
  }

  /** Create the `crukx_*` tables if missing. Idempotent and safe to run concurrently. */
  async migrate(): Promise<void> {
    await this.#rows(MIGRATION);
    const [row] = await this.#rows(
      "SELECT max(version) AS version FROM crukx_schema",
    );
    const version = Number(row?.version);
    if (version > SCHEMA_VERSION) {
      throw new Error(
        `Crukx Postgres schema v${version} is newer than this SDK (v${SCHEMA_VERSION})`,
      );
    }
  }

  /**
   * Unlike SqliteStore this never takes over early from a process that looks dead: serverless
   * instances can share hostname, boot id and PID namespace, so a live owner could look dead.
   * An interrupted run becomes available when its lease expires.
   */
  async acquireRun(key: RunKey, owner: string, ttlMs: number) {
    const [row] = await this.#rows(
      `INSERT INTO crukx_runs AS r
         (tenant, workflow, version, run_id, status, lease_owner, lease_expires, created_at, updated_at)
       VALUES ($1, $2, $3, $4, 'running', $5, ${NOW} + $6::bigint, ${NOW}, ${NOW})
       ON CONFLICT (tenant, workflow, version, run_id) DO UPDATE SET
         status = 'running', lease_owner = excluded.lease_owner, lease_expires = excluded.lease_expires,
         updated_at = excluded.updated_at, error = NULL
       WHERE r.lease_owner IS NULL OR r.lease_owner = excluded.lease_owner OR r.lease_expires <= ${NOW}
       RETURNING *`,
      [...k(key), owner, ttlMs],
    );
    if (row) return toRun(row);
    const holder = (await this.getRun(key))?.leaseOwner;
    throw new RunInProgressError(key.runId, holder ?? "another process");
  }

  async renewLease(key: RunKey, owner: string, ttlMs: number) {
    const rows = await this.#rows(
      `UPDATE crukx_runs SET lease_expires = ${NOW} + $6::bigint
       WHERE ${KEY} AND lease_owner = $5 RETURNING 1 AS ok`,
      [...k(key), owner, ttlMs],
    );
    return rows.length === 1;
  }

  /** Runs a fenced write that returns one row; no row means the lease was lost. */
  async #fenced(key: RunKey, owner: string, sql: string, params: unknown[]) {
    const [row] = await this.#rows(sql, [...k(key), owner, ...params]);
    if (!row) throw new LeaseLostError(key.runId);
    return row;
  }

  async finishRun(
    key: RunKey,
    owner: string,
    status: "completed" | "failed",
    error?: string,
  ) {
    await this.#fenced(
      key,
      owner,
      `UPDATE crukx_runs SET status = $6, error = $7, lease_owner = NULL, lease_expires = NULL, updated_at = ${NOW}
       WHERE ${KEY} AND lease_owner = $5 RETURNING 1 AS ok`,
      [status, error === undefined ? null : text(error)],
    );
  }

  async getRun(key: RunKey) {
    const [row] = await this.#rows(
      `SELECT * FROM crukx_runs WHERE ${KEY}`,
      k(key),
    );
    return row && toRun(row);
  }

  async getStep(key: RunKey, name: string) {
    const [row] = await this.#rows(
      `SELECT * FROM crukx_steps WHERE ${KEY} AND name = $5`,
      [...k(key), name],
    );
    return row && toStep(row);
  }

  async listSteps(key: RunKey) {
    const rows = await this.#rows(
      `SELECT * FROM crukx_steps WHERE ${KEY} ORDER BY started_at, name`,
      k(key),
    );
    return rows.map(toStep);
  }

  async startStep(
    key: RunKey,
    owner: string,
    name: string,
    inputHash: string,
    sideEffect: SideEffectPolicy | null,
  ) {
    const row = await this.#fenced(
      key,
      owner,
      `${LEASE}
       INSERT INTO crukx_steps AS s
         (tenant, workflow, version, run_id, name, status, input_hash, side_effect, attempts, started_at)
       SELECT $1, $2, $3, $4, $6, 'running', $7, $8, 1, ${NOW} FROM lease
       ON CONFLICT (tenant, workflow, version, run_id, name) DO UPDATE SET
         status = 'running', input_hash = excluded.input_hash, side_effect = excluded.side_effect,
         output = NULL, output_hash = NULL, error = NULL, duration_ms = NULL, usage = NULL,
         fatal = FALSE, attempts = s.attempts + 1, started_at = excluded.started_at, finished_at = NULL
       RETURNING attempts`,
      [name, inputHash, sideEffect],
    );
    return Number(row.attempts);
  }

  async completeStep(
    key: RunKey,
    owner: string,
    name: string,
    output: string,
    outputHash: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
  ) {
    // The key is completed by the same statement, and the step only if the key was.
    const idem = idempotencyKey !== undefined;
    await this.#fenced(
      key,
      owner,
      `${LEASE}${
        idem
          ? `, i AS (
       UPDATE crukx_idempotency_keys SET status = 'completed', output = $7, output_hash = $8,
         duration_ms = $9::bigint, usage = $10, finished_at = ${NOW}
       WHERE tenant = $1 AND key = $11 AND owner = $5 AND status = 'running'
         AND EXISTS (SELECT 1 FROM lease)
       RETURNING 1)`
          : ""
      }
       UPDATE crukx_steps SET status = 'completed', output = $7, output_hash = $8,
         duration_ms = $9::bigint, usage = $10, finished_at = ${NOW}
       WHERE ${KEY} AND name = $6 AND status = 'running' AND EXISTS (SELECT 1 FROM lease)
         ${idem ? "AND EXISTS (SELECT 1 FROM i)" : ""}
       RETURNING 1 AS ok`,
      [
        name,
        output,
        outputHash,
        durationMs,
        json(usage),
        ...(idem ? [idempotencyKey] : []),
      ],
    );
  }

  async failStep(
    key: RunKey,
    owner: string,
    name: string,
    error: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
    fatal = false,
  ) {
    const idem = idempotencyKey !== undefined;
    // $6=name, $7=error, $8=durationMs, $9=usage; idempotencyKey (when present) is $10,
    // and fatal is $10 when not idem, $11 when idem.
    const fatalPos = idem ? 11 : 10;
    await this.#fenced(
      key,
      owner,
      `${LEASE}${
        idem
          ? `, d AS (
       DELETE FROM crukx_idempotency_keys
       WHERE tenant = $1 AND key = $10 AND owner = $5 AND status = 'running'
         AND EXISTS (SELECT 1 FROM lease))`
          : ""
      }
       UPDATE crukx_steps SET status = 'failed', error = $7, duration_ms = $8::bigint,
         usage = $9, finished_at = ${NOW}, fatal = $${fatalPos}::boolean
       WHERE ${KEY} AND name = $6 AND status = 'running' AND EXISTS (SELECT 1 FROM lease)
       RETURNING 1 AS ok`,
      [
        name,
        text(error),
        durationMs,
        json(usage),
        ...(idem ? [idempotencyKey] : []),
        fatal,
      ],
    );
  }

  async copyStep(key: RunKey, owner: string, s: StepRecord) {
    await this.#fenced(
      key,
      owner,
      `${LEASE}
       INSERT INTO crukx_steps
         (tenant, workflow, version, run_id, name, status, input_hash, output, output_hash,
          attempts, duration_ms, usage, started_at, finished_at, side_effect)
       SELECT $1, $2, $3, $4, $6, 'completed', $7, $8, $9, 0, $10::bigint, $11, $12::bigint, $13::bigint, $14
       FROM lease
       ON CONFLICT (tenant, workflow, version, run_id, name) DO UPDATE SET
         status = 'completed', input_hash = excluded.input_hash, side_effect = excluded.side_effect,
         output = excluded.output, output_hash = excluded.output_hash, error = NULL, attempts = 0,
         duration_ms = excluded.duration_ms, usage = excluded.usage,
         started_at = excluded.started_at, finished_at = excluded.finished_at
       RETURNING 1 AS ok`,
      [
        s.name,
        s.inputHash,
        s.output,
        s.outputHash,
        s.durationMs,
        json(s.usage),
        s.startedAt,
        s.finishedAt,
        s.sideEffect,
      ],
    );
  }

  /**
   * The claim itself is one statement: insert the key, or take over a key whose holder is dead
   * when allowed. Only when nothing was claimed is the row read, to say why.
   */
  async claimIdempotencyKey(
    key: RunKey,
    owner: string,
    step: string,
    idempotencyKey: string,
    inputHash: string,
    options: { takeOver: boolean },
  ): Promise<IdempotencyClaim> {
    for (let i = 0; i < CLAIM_TRIES; i++) {
      const claimed = await this.#rows(
        `${LEASE}
         INSERT INTO crukx_idempotency_keys AS i
           (tenant, key, input_hash, status, owner, workflow, version, run_id, step, attempts, started_at)
         SELECT $1, $6, $7, 'running', $5, $2, $3, $4, $8, 1, ${NOW} FROM lease
         ON CONFLICT (tenant, key) DO UPDATE SET
           owner = excluded.owner, workflow = excluded.workflow, version = excluded.version,
           run_id = excluded.run_id, step = excluded.step, attempts = i.attempts + 1,
           started_at = excluded.started_at
         WHERE $9::boolean AND i.status = 'running' AND i.input_hash = excluded.input_hash
           AND NOT ${HOLDER_LIVE}
         RETURNING 1 AS ok`,
        [...k(key), owner, idempotencyKey, inputHash, step, options.takeOver],
      );
      if (claimed.length === 1) return { status: "claimed" };
      const [row] = await this.#rows(
        `SELECT i.*, ${HOLDER_LIVE} AS live,
           EXISTS (SELECT 1 FROM crukx_runs WHERE ${KEY} AND lease_owner = $5) AS leased
         FROM (SELECT 1) one
         LEFT JOIN crukx_idempotency_keys i ON i.tenant = $1 AND i.key = $6`,
        [...k(key), owner, idempotencyKey],
      );
      if (!row?.leased) throw new LeaseLostError(key.runId);
      // Deleted (its holder failed) or taken over since the claim: claim again.
      if (row.key === null) continue;
      if (row.input_hash !== inputHash) return { status: "conflict" };
      if (row.status === "completed") return toCompletedClaim(row);
      const runId = row.run_id as string;
      if (row.live) return { status: "in-use", runId };
      if (!options.takeOver) return { status: "uncertain", runId };
    }
    throw new Error(
      `could not claim idempotency key "${idempotencyKey}" after ${CLAIM_TRIES} tries`,
    );
  }

  async recordEvent(e: CrukxEvent) {
    await this.#rows(
      `INSERT INTO crukx_events (tenant, workflow, version, run_id, type, at, body)
       VALUES ($1, $2, $3, $4, $5, $6::bigint, $7)`,
      [...k(e), e.type, e.at, JSON.stringify(e)],
    );
  }

  async listEvents(key: RunKey) {
    const rows = await this.#rows(
      `SELECT body FROM crukx_events WHERE ${KEY} ORDER BY id`,
      k(key),
    );
    return rows.map((r) => JSON.parse(r.body as string) as CrukxEvent);
  }

  /**
   * One statement: the runs are deleted and locked first, so a concurrent acquireRun either
   * resumed the run before (it is no longer completed and is kept) or recreates it after.
   */
  async purgeCompletedRunsOlderThan(tenant: string, maxAgeMs: number) {
    const rows = await this.#rows(
      `${DELETE_RUNS(`SELECT tenant, workflow, version, run_id FROM crukx_runs
         WHERE tenant = $1 AND status = 'completed' AND updated_at < ${NOW} - $2::bigint
         FOR UPDATE SKIP LOCKED`)}`,
      [tenant, maxAgeMs],
    );
    return rows.length;
  }

  async evictOldestCompletedRun(tenant: string) {
    const rows = await this.#rows(
      DELETE_RUNS(`SELECT tenant, workflow, version, run_id FROM crukx_runs
         WHERE tenant = $1 AND status = 'completed'
         ORDER BY updated_at, workflow, version, run_id LIMIT 1
         FOR UPDATE SKIP LOCKED`),
      [tenant],
    );
    return rows.length > 0;
  }

  /**
   * Close the store and end the connection pool, when this store owns one. Stores created by
   * `postgresStore` end their pool here; stores wrapping a client you created are unchanged.
   */
  close() {
    this.#onClose?.();
  }
}

/**
 * Build a `PostgresStore` backed by a `pg` connection pool from a connection string.
 * `pg` is loaded lazily so the rest of `@crukxdev/sdk` stays dependency-free. Run
 * `store.migrate()` once per deploy. Call `store.close()` to end the pool (serverless
 * cold starts reuse a warm pool).
 *
 * ```ts
 * import { postgresStore } from "@crukxdev/sdk/pg";
 * import { Crukx } from "@crukxdev/sdk";
 *
 * const store = await postgresStore(
 *   "postgres://postgres:test@localhost:5432/crukx",
 *   { max: 10 },
 * );
 * await store.migrate();
 * const crukx = new Crukx({ store, tenant: "acme" });
 * ```
 */
export async function postgresStore(
  connectionString: string,
  options: { max?: number } = {},
): Promise<PostgresStore> {
  const { Pool } = await import("pg");
  const pool = new Pool({
    connectionString,
    max: options.max ?? 10,
  });
  return new PostgresStore(pool, {
    onClose: () => pool.end(),
  });
}
