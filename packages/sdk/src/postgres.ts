import { LeaseLostError, RunInProgressError } from "./errors.js";
import {
  type CrukxEvent,
  type RunKey,
  type SideEffectPolicy,
  type StepRecord,
  type Store,
  type Usage,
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

const SCHEMA_VERSION = 1;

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

  constructor(client: PostgresClient) {
    this.#client = client;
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
         attempts = s.attempts + 1, started_at = excluded.started_at, finished_at = NULL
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
  ) {
    await this.#fenced(
      key,
      owner,
      `${LEASE}
       UPDATE crukx_steps SET status = 'completed', output = $7, output_hash = $8,
         duration_ms = $9::bigint, usage = $10, finished_at = ${NOW}
       WHERE ${KEY} AND name = $6 AND status = 'running' AND EXISTS (SELECT 1 FROM lease)
       RETURNING 1 AS ok`,
      [name, output, outputHash, durationMs, json(usage)],
    );
  }

  async failStep(
    key: RunKey,
    owner: string,
    name: string,
    error: string,
    durationMs: number,
    usage: Usage | null,
  ) {
    await this.#fenced(
      key,
      owner,
      `${LEASE}
       UPDATE crukx_steps SET status = 'failed', error = $7, duration_ms = $8::bigint,
         usage = $9, finished_at = ${NOW}
       WHERE ${KEY} AND name = $6 AND status = 'running' AND EXISTS (SELECT 1 FROM lease)
       RETURNING 1 AS ok`,
      [name, text(error), durationMs, json(usage)],
    );
  }

  async copyStep(key: RunKey, owner: string, s: StepRecord) {
    await this.#fenced(
      key,
      owner,
      `${LEASE}
       INSERT INTO crukx_steps
         (tenant, workflow, version, run_id, name, status, input_hash, output, output_hash,
          attempts, duration_ms, usage, started_at, finished_at)
       SELECT $1, $2, $3, $4, $6, 'completed', $7, $8, $9, 0, $10::bigint, $11, $12::bigint, $13::bigint
       FROM lease
       ON CONFLICT (tenant, workflow, version, run_id, name) DO UPDATE SET
         status = 'completed', input_hash = excluded.input_hash, side_effect = NULL,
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
      ],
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

  /** No-op: end the pool you passed in yourself. */
  close() {}
}
