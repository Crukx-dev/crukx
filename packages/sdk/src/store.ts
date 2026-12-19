import { closeSync, mkdirSync, openSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  CrukxError,
  InvalidArgumentError,
  LeaseLostError,
  RunInProgressError,
} from "./errors.js";

export interface RunKey {
  tenant: string;
  workflow: string;
  version: string;
  runId: string;
}

export type Status = "running" | "completed" | "failed";
export type SideEffectPolicy = "reuse-result" | "execute-again";

/** Usage reported by a step. Only numbers the provider actually reported; never estimated. */
export interface Usage {
  inputTokens?: number;
  outputTokens?: number;
  costUsd?: number;
  model?: string;
  provider?: string;
}

export interface RunRecord extends RunKey {
  status: Status;
  leaseOwner: string | null;
  leaseExpires: number | null;
  createdAt: number;
  updatedAt: number;
  error: string | null;
}

export interface RunFilter {
  workflow?: string;
  version?: string;
  runId?: string;
  status?: Status;
  /** At most this many runs. Default 50. */
  limit?: number;
}

/** `listRuns` as SQL: a WHERE clause over the filter and its arguments, `$n` or `?` style. */
export function runFilterSql(
  tenant: string,
  filter: RunFilter,
  param: (i: number) => string,
): { where: string; args: (string | number)[]; limit: number } {
  const args: (string | number)[] = [tenant];
  const where = [`tenant = ${param(1)}`];
  for (const [column, value] of [
    ["workflow", filter.workflow],
    ["version", filter.version],
    ["run_id", filter.runId],
    ["status", filter.status],
  ] as const) {
    if (value === undefined) continue;
    args.push(value);
    where.push(`${column} = ${param(args.length)}`);
  }
  const limit = filter.limit ?? 50;
  if (!(Number.isInteger(limit) && limit > 0))
    throw new InvalidArgumentError("limit must be a positive integer");
  return { where: where.join(" AND "), args, limit };
}

export interface StepRecord {
  name: string;
  status: Status;
  inputHash: string;
  sideEffect: SideEffectPolicy | null;
  /** Canonical JSON envelope `{"value":...}`; null unless completed. */
  output: string | null;
  outputHash: string | null;
  error: string | null;
  attempts: number;
  durationMs: number | null;
  usage: Usage | null;
  startedAt: number;
  finishedAt: number | null;
  /** The step failed fatally (poison pill); resume must not re-execute it. */
  fatal: boolean;
}

export type CrukxEvent = RunKey & {
  at: number;
} & (
    | { type: "run.started" | "run.completed" }
    | { type: "run.failed"; error: string }
    | {
        type: "step.executed";
        step: string;
        attempt: number;
        durationMs: number;
        /** UTF-8 bytes of the canonical `{ input, version }` the step was keyed on. */
        inputBytes?: number;
        /** UTF-8 bytes of the stored result. */
        outputBytes?: number;
        usage: Usage | null;
      }
    | {
        type: "step.failed";
        step: string;
        usage: Usage | null;
        attempt: number;
        durationMs: number;
        inputBytes?: number;
        error: string;
      }
    | {
        type: "step.reused";
        step: string;
        /** Run the result came from: this run, the `forkFrom` run, or the run that completed the step's `idempotencyKey`. */
        fromRunId: string;
        /** The step was recorded under this old name (see `previousNames`). */
        renamedFrom?: string;
        /** UTF-8 bytes of the reused result. */
        outputBytes?: number;
        avoided: { durationMs: number | null; usage: Usage | null };
      }
  );

/** Outcome of claiming an idempotency key for one step execution. */
export type IdempotencyClaim =
  /** This execution holds the key now and must execute the step. */
  | { status: "claimed" }
  /** The effect already completed under this key; its recorded result. */
  | {
      status: "completed";
      runId: string;
      output: string;
      outputHash: string;
      durationMs: number | null;
      usage: Usage | null;
      startedAt: number;
      finishedAt: number | null;
    }
  /** The key was used with a different input hash. */
  | { status: "conflict" }
  /** A live execution holds the key. */
  | { status: "in-use"; runId: string }
  /** A dead execution held the key mid-effect, and takeover was not allowed. */
  | { status: "uncertain"; runId: string };

/** Persistence for runs, steps and events. All writes after acquireRun are fenced on `owner`. */
export interface Store {
  /** Take the run's lease, creating the run if new. Throws RunInProgressError if held by a live owner. */
  acquireRun(
    key: RunKey,
    owner: string,
    ttlMs: number,
    isOwnerDead: (owner: string) => boolean,
  ): Promise<RunRecord>;
  renewLease(key: RunKey, owner: string, ttlMs: number): Promise<boolean>;
  finishRun(
    key: RunKey,
    owner: string,
    status: "completed" | "failed",
    error?: string,
  ): Promise<void>;
  getRun(key: RunKey): Promise<RunRecord | undefined>;
  getStep(key: RunKey, name: string): Promise<StepRecord | undefined>;
  listSteps(key: RunKey): Promise<StepRecord[]>;
  /** Mark a step running (clearing any previous result); returns the attempt number. */
  startStep(
    key: RunKey,
    owner: string,
    name: string,
    inputHash: string,
    sideEffect: SideEffectPolicy | null,
  ): Promise<number>;
  /**
   * Atomically record a completed step: status, output and output hash together. With
   * `idempotencyKey`, the claimed key is completed with the same output in the same write.
   */
  completeStep(
    key: RunKey,
    owner: string,
    name: string,
    output: string,
    outputHash: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
  ): Promise<void>;
  /** With `idempotencyKey`, the claim on it is released in the same write. */
  failStep(
    key: RunKey,
    owner: string,
    name: string,
    error: string,
    durationMs: number,
    usage: Usage | null,
    idempotencyKey?: string,
    fatal?: boolean,
  ): Promise<void>;
  /**
   * Optional: needed only for steps that set `idempotencyKey`. Atomically claim a
   * tenant-scoped key for this step execution, fenced on the run lease. A key held by a dead
   * execution that never completed is taken over only when `takeOver` is true.
   */
  claimIdempotencyKey?(
    key: RunKey,
    owner: string,
    step: string,
    idempotencyKey: string,
    inputHash: string,
    options: { takeOver: boolean; isOwnerDead: (owner: string) => boolean },
  ): Promise<IdempotencyClaim>;
  /** Copy a completed step from another run (forkFrom). */
  copyStep(key: RunKey, owner: string, step: StepRecord): Promise<void>;
  recordEvent(event: CrukxEvent): Promise<void>;
  listEvents(key: RunKey): Promise<CrukxEvent[]>;
  /**
   * Optional retention support. Delete this tenant's completed runs (and their steps and
   * events) last updated more than `maxAgeMs` ago, by the store's clock. Never touches
   * running or failed runs, and never the idempotency key ledger. Returns the number deleted.
   */
  purgeCompletedRunsOlderThan?(
    tenant: string,
    maxAgeMs: number,
  ): Promise<number>;
  /**
   * Optional size-cap support. Delete this tenant's least recently updated completed run, with
   * its steps and events. Returns false when the tenant has no completed run.
   */
  evictOldestCompletedRun?(tenant: string): Promise<boolean>;
  /**
   * Optional: this tenant's runs, most recently updated first, filtered by every field given.
   * Used by `crukx.listRuns`, the CLI and the local dashboard.
   */
  listRuns?(tenant: string, filter?: RunFilter): Promise<RunRecord[]>;
  /** Optional size-cap support: bytes the stored data occupies, excluding free pages. */
  usedBytes?(): Promise<number>;
  /** Optional: give space freed by deletes back to the file system. Best-effort. */
  compact?(): Promise<void>;
  close(): void;
}

const SCHEMA_VERSION = 3;
/** How long to wait for another process's lock. */
const BUSY_MS = 5000;

const MIGRATIONS: Record<number, string> = {
  1: `
    CREATE TABLE runs (
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
      lease_owner TEXT, lease_expires INTEGER,
      created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, error TEXT,
      PRIMARY KEY (tenant, workflow, version, run_id)
    );
    CREATE TABLE steps (
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      name TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('running','completed','failed')),
      input_hash TEXT NOT NULL, side_effect TEXT,
      output TEXT, output_hash TEXT, error TEXT,
      attempts INTEGER NOT NULL, duration_ms INTEGER, usage TEXT,
      started_at INTEGER NOT NULL, finished_at INTEGER,
      PRIMARY KEY (tenant, workflow, version, run_id, name),
      CHECK (status <> 'completed' OR (output IS NOT NULL AND output_hash IS NOT NULL))
    );
    CREATE TABLE events (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      tenant TEXT NOT NULL, workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL,
      type TEXT NOT NULL, at INTEGER NOT NULL, body TEXT NOT NULL
    );
    CREATE INDEX events_run ON events (tenant, workflow, version, run_id, id);
  `,
  2: `
    CREATE TABLE idempotency_keys (
      tenant TEXT NOT NULL, key TEXT NOT NULL,
      input_hash TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('running','completed')),
      owner TEXT NOT NULL,
      workflow TEXT NOT NULL, version TEXT NOT NULL, run_id TEXT NOT NULL, step TEXT NOT NULL,
      output TEXT, output_hash TEXT, duration_ms INTEGER, usage TEXT,
      attempts INTEGER NOT NULL, started_at INTEGER NOT NULL, finished_at INTEGER,
      PRIMARY KEY (tenant, key),
      CHECK (status <> 'completed' OR (output IS NOT NULL AND output_hash IS NOT NULL))
    );
  `,
  3: `
    ALTER TABLE steps ADD COLUMN fatal INTEGER NOT NULL DEFAULT 0;
  `,
};

const KEY_WHERE = "tenant = ? AND workflow = ? AND version = ? AND run_id = ?";
const k = (key: RunKey) =>
  [key.tenant, key.workflow, key.version, key.runId] as const;

type Row = Record<string, unknown>;

/** Local store on SQLite via node:sqlite (no native dependency). Safe across processes (WAL + busy timeout). */
export class SqliteStore implements Store {
  readonly #db: DatabaseSync;

  /** `readOnly` opens an existing state db without creating, migrating or locking it. */
  constructor(path: string, options: { readOnly?: boolean } = {}) {
    if (options.readOnly) {
      this.#db = new DatabaseSync(path, { readOnly: true });
      const { user_version } = this.#db
        .prepare("PRAGMA user_version")
        .get() as {
        user_version: number;
      };
      // Inspecting needs only runs, steps and events, which every schema version has.
      if (user_version < 1 || user_version > SCHEMA_VERSION) {
        this.#db.close();
        throw new Error(
          `${path} is not a Crukx state db for this SDK (schema v${user_version}, expected v${SCHEMA_VERSION})`,
        );
      }
      return;
    }
    if (path !== ":memory:") createPrivately(path);
    this.#db = new DatabaseSync(path);
    this.#db.exec(
      `PRAGMA busy_timeout = ${BUSY_MS}; PRAGMA synchronous = FULL;`,
    );
    this.#enableWal();
    this.#migrate();
  }

  /**
   * SQLite reports "database is locked" at once, ignoring busy_timeout, when several processes
   * switch a new database to WAL together. Retry here so that starting together is safe.
   */
  #enableWal() {
    const deadline = Date.now() + BUSY_MS;
    for (;;) {
      try {
        this.#db.exec("PRAGMA journal_mode = WAL");
        return;
      } catch (e) {
        const busy = ((e as { errcode?: number }).errcode ?? 0) % 256 === 5;
        if (!busy || Date.now() > deadline) {
          this.#db.close();
          throw e;
        }
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
      }
    }
  }

  #migrate() {
    this.#tx(() => {
      const row = this.#db.prepare("PRAGMA user_version").get() as {
        user_version: number;
      };
      if (row.user_version > SCHEMA_VERSION) {
        throw new CrukxError(
          "SCHEMA_TOO_NEW",
          `state db schema v${row.user_version} is newer than this SDK (v${SCHEMA_VERSION})`,
        );
      }
      for (let v = row.user_version + 1; v <= SCHEMA_VERSION; v++) {
        this.#db.exec(MIGRATIONS[v] as string);
        this.#db.exec(`PRAGMA user_version = ${v}`);
      }
    });
  }

  /** BEGIN IMMEDIATE takes the write lock up front, so check-then-write is race-free across processes. */
  #tx<T>(fn: () => T): T {
    this.#db.exec("BEGIN IMMEDIATE");
    try {
      const r = fn();
      this.#db.exec("COMMIT");
      return r;
    } catch (e) {
      this.#db.exec("ROLLBACK");
      throw e;
    }
  }

  #fenced<T>(key: RunKey, owner: string, fn: () => T): T {
    return this.#tx(() => {
      const r = this.#db
        .prepare(`SELECT lease_owner FROM runs WHERE ${KEY_WHERE}`)
        .get(...k(key)) as Row | undefined;
      if (r?.lease_owner !== owner) throw new LeaseLostError(key.runId);
      return fn();
    });
  }

  async acquireRun(
    key: RunKey,
    owner: string,
    ttlMs: number,
    isOwnerDead: (o: string) => boolean,
  ) {
    const now = Date.now();
    return this.#tx(() => {
      const row = this.#db
        .prepare(`SELECT * FROM runs WHERE ${KEY_WHERE}`)
        .get(...k(key)) as Row | undefined;
      if (row) {
        const holder = row.lease_owner as string | null;
        if (
          holder &&
          holder !== owner &&
          (row.lease_expires as number) > now &&
          !isOwnerDead(holder)
        ) {
          throw new RunInProgressError(key.runId, holder);
        }
        this.#db
          .prepare(
            `UPDATE runs SET status = 'running', lease_owner = ?, lease_expires = ?, updated_at = ?, error = NULL WHERE ${KEY_WHERE}`,
          )
          .run(owner, now + ttlMs, now, ...k(key));
      } else {
        this.#db
          .prepare(
            "INSERT INTO runs (tenant, workflow, version, run_id, status, lease_owner, lease_expires, created_at, updated_at) VALUES (?, ?, ?, ?, 'running', ?, ?, ?, ?)",
          )
          .run(...k(key), owner, now + ttlMs, now, now);
      }
      return toRun(
        this.#db
          .prepare(`SELECT * FROM runs WHERE ${KEY_WHERE}`)
          .get(...k(key)) as Row,
      );
    });
  }

  async renewLease(key: RunKey, owner: string, ttlMs: number) {
    const r = this.#db
      .prepare(
        `UPDATE runs SET lease_expires = ? WHERE ${KEY_WHERE} AND lease_owner = ?`,
      )
      .run(Date.now() + ttlMs, ...k(key), owner);
    return r.changes === 1;
  }

  async finishRun(
    key: RunKey,
    owner: string,
    status: "completed" | "failed",
    error?: string,
  ) {
    this.#fenced(key, owner, () => {
      this.#db
        .prepare(
          `UPDATE runs SET status = ?, error = ?, lease_owner = NULL, lease_expires = NULL, updated_at = ? WHERE ${KEY_WHERE}`,
        )
        .run(status, error ?? null, Date.now(), ...k(key));
    });
  }

  async getRun(key: RunKey) {
    const row = this.#db
      .prepare(`SELECT * FROM runs WHERE ${KEY_WHERE}`)
      .get(...k(key)) as Row | undefined;
    return row && toRun(row);
  }

  async listRuns(tenant: string, filter: RunFilter = {}) {
    const { where, args, limit } = runFilterSql(tenant, filter, () => "?");
    const rows = this.#db
      .prepare(
        `SELECT * FROM runs WHERE ${where} ORDER BY updated_at DESC, workflow, version, run_id LIMIT ?`,
      )
      .all(...args, limit) as Row[];
    return rows.map(toRun);
  }

  async getStep(key: RunKey, name: string) {
    const row = this.#db
      .prepare(`SELECT * FROM steps WHERE ${KEY_WHERE} AND name = ?`)
      .get(...k(key), name) as Row | undefined;
    return row && toStep(row);
  }

  async listSteps(key: RunKey) {
    return (
      this.#db
        .prepare(
          `SELECT * FROM steps WHERE ${KEY_WHERE} ORDER BY started_at, rowid`,
        )
        .all(...k(key)) as Row[]
    ).map(toStep);
  }

  async startStep(
    key: RunKey,
    owner: string,
    name: string,
    inputHash: string,
    sideEffect: SideEffectPolicy | null,
  ) {
    return this.#fenced(key, owner, () => {
      const row = this.#db
        .prepare(
          `INSERT INTO steps (tenant, workflow, version, run_id, name, status, input_hash, side_effect, attempts, started_at)
           VALUES (?, ?, ?, ?, ?, 'running', ?, ?, 1, ?)
           ON CONFLICT (tenant, workflow, version, run_id, name) DO UPDATE SET
             status = 'running', input_hash = excluded.input_hash, side_effect = excluded.side_effect,
             output = NULL, output_hash = NULL, error = NULL, duration_ms = NULL, usage = NULL,
             fatal = 0, attempts = steps.attempts + 1, started_at = excluded.started_at, finished_at = NULL
           RETURNING attempts`,
        )
        .get(...k(key), name, inputHash, sideEffect, Date.now()) as {
        attempts: number;
      };
      return row.attempts;
    });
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
    this.#fenced(key, owner, () => {
      if (idempotencyKey !== undefined) {
        const i = this.#db
          .prepare(
            `UPDATE idempotency_keys SET status = 'completed', output = ?, output_hash = ?,
               duration_ms = ?, usage = ?, finished_at = ?
             WHERE tenant = ? AND key = ? AND owner = ? AND status = 'running'`,
          )
          .run(
            output,
            outputHash,
            durationMs,
            usage && JSON.stringify(usage),
            Date.now(),
            key.tenant,
            idempotencyKey,
            owner,
          );
        if (i.changes !== 1) throw new LeaseLostError(key.runId);
      }
      const r = this.#db
        .prepare(
          `UPDATE steps SET status = 'completed', output = ?, output_hash = ?, duration_ms = ?, usage = ?, finished_at = ?
           WHERE ${KEY_WHERE} AND name = ? AND status = 'running'`,
        )
        .run(
          output,
          outputHash,
          durationMs,
          usage && JSON.stringify(usage),
          Date.now(),
          ...k(key),
          name,
        );
      if (r.changes !== 1) throw new LeaseLostError(key.runId);
    });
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
    this.#fenced(key, owner, () => {
      if (idempotencyKey !== undefined) {
        this.#db
          .prepare(
            "DELETE FROM idempotency_keys WHERE tenant = ? AND key = ? AND owner = ? AND status = 'running'",
          )
          .run(key.tenant, idempotencyKey, owner);
      }
      this.#db
        .prepare(
          `UPDATE steps SET status = 'failed', error = ?, duration_ms = ?, usage = ?, finished_at = ?, fatal = ?
           WHERE ${KEY_WHERE} AND name = ? AND status = 'running'`,
        )
        .run(
          error,
          durationMs,
          usage && JSON.stringify(usage),
          Date.now(),
          fatal ? 1 : 0,
          ...k(key),
          name,
        );
    });
  }

  async copyStep(key: RunKey, owner: string, s: StepRecord) {
    this.#fenced(key, owner, () => {
      this.#db
        .prepare(
          `INSERT OR REPLACE INTO steps (tenant, workflow, version, run_id, name, status, input_hash, side_effect,
             output, output_hash, error, attempts, duration_ms, usage, started_at, finished_at)
           VALUES (?, ?, ?, ?, ?, 'completed', ?, ?, ?, ?, NULL, 0, ?, ?, ?, ?)`,
        )
        .run(
          ...k(key),
          s.name,
          s.inputHash,
          s.sideEffect,
          s.output,
          s.outputHash,
          s.durationMs,
          s.usage && JSON.stringify(s.usage),
          s.startedAt,
          s.finishedAt,
        );
    });
  }

  async claimIdempotencyKey(
    key: RunKey,
    owner: string,
    step: string,
    idempotencyKey: string,
    inputHash: string,
    options: { takeOver: boolean; isOwnerDead: (owner: string) => boolean },
  ): Promise<IdempotencyClaim> {
    const now = Date.now();
    return this.#fenced(key, owner, () => {
      const row = this.#db
        .prepare("SELECT * FROM idempotency_keys WHERE tenant = ? AND key = ?")
        .get(key.tenant, idempotencyKey) as Row | undefined;
      if (!row) {
        this.#db
          .prepare(
            `INSERT INTO idempotency_keys (tenant, key, input_hash, status, owner, workflow, version, run_id, step, attempts, started_at)
             VALUES (?, ?, ?, 'running', ?, ?, ?, ?, ?, 1, ?)`,
          )
          .run(
            key.tenant,
            idempotencyKey,
            inputHash,
            owner,
            key.workflow,
            key.version,
            key.runId,
            step,
            now,
          );
        return { status: "claimed" };
      }
      if (row.input_hash !== inputHash) return { status: "conflict" };
      const runId = row.run_id as string;
      if (row.status === "completed") return toCompletedClaim(row);
      const holder = row.owner as string;
      const run = this.#db
        .prepare(
          `SELECT lease_owner, lease_expires FROM runs WHERE ${KEY_WHERE}`,
        )
        .get(
          key.tenant,
          row.workflow as string,
          row.version as string,
          runId,
        ) as Row | undefined;
      const live =
        run?.lease_owner === holder &&
        (run.lease_expires as number) > now &&
        !options.isOwnerDead(holder);
      if (live) return { status: "in-use", runId };
      if (!options.takeOver) return { status: "uncertain", runId };
      this.#db
        .prepare(
          `UPDATE idempotency_keys SET owner = ?, workflow = ?, version = ?, run_id = ?, step = ?,
             attempts = attempts + 1, started_at = ? WHERE tenant = ? AND key = ?`,
        )
        .run(
          owner,
          key.workflow,
          key.version,
          key.runId,
          step,
          now,
          key.tenant,
          idempotencyKey,
        );
      return { status: "claimed" };
    });
  }

  async recordEvent(e: CrukxEvent) {
    this.#db
      .prepare(
        "INSERT INTO events (tenant, workflow, version, run_id, type, at, body) VALUES (?, ?, ?, ?, ?, ?, ?)",
      )
      .run(...k(e), e.type, e.at, JSON.stringify(e));
  }

  async listEvents(key: RunKey) {
    return (
      this.#db
        .prepare(`SELECT body FROM events WHERE ${KEY_WHERE} ORDER BY id`)
        .all(...k(key)) as { body: string }[]
    ).flatMap((r) => parseEvent(r.body));
  }

  async purgeCompletedRunsOlderThan(tenant: string, maxAgeMs: number) {
    const cutoff = Date.now() - maxAgeMs;
    return this.#tx(() => {
      const rows = this.#db
        .prepare(
          `SELECT tenant, workflow, version, run_id FROM runs
           WHERE tenant = ? AND status = 'completed' AND updated_at < ?`,
        )
        .all(tenant, cutoff) as Row[];
      for (const row of rows) this.#deleteRun(row);
      return rows.length;
    });
  }

  async evictOldestCompletedRun(tenant: string) {
    return this.#tx(() => {
      const row = this.#db
        .prepare(
          `SELECT tenant, workflow, version, run_id FROM runs
           WHERE tenant = ? AND status = 'completed'
           ORDER BY updated_at, workflow, version, run_id LIMIT 1`,
        )
        .get(tenant) as Row | undefined;
      if (!row) return false;
      this.#deleteRun(row);
      return true;
    });
  }

  /**
   * Pages in use, not file size: deleted rows only free pages inside the file, and in WAL mode
   * the -wal file can grow while data shrinks, so file sizes cannot tell when to stop evicting.
   */
  async usedBytes() {
    const one = (pragma: string) =>
      Number(
        Object.values(this.#db.prepare(`PRAGMA ${pragma}`).get() ?? {})[0],
      );
    return (one("page_count") - one("freelist_count")) * one("page_size");
  }

  /** VACUUM, then truncate the WAL, so freed pages leave the disk. Skipped if another connection is busy. */
  async compact() {
    try {
      this.#db.exec("VACUUM");
      this.#db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    } catch {
      // Another connection holds a transaction; the space is reused by later writes anyway.
    }
  }

  /** Inside a transaction: delete one run with its steps and events. */
  #deleteRun(row: Row) {
    const key = [row.tenant, row.workflow, row.version, row.run_id] as string[];
    for (const table of ["events", "steps", "runs"])
      this.#db.prepare(`DELETE FROM ${table} WHERE ${KEY_WHERE}`).run(...key);
  }

  close() {
    this.#db.close();
  }
}

/** Postgres drivers return BIGINT as a string. */
const num = (v: unknown) => (v === null ? null : Number(v));

export function toRun(r: Row): RunRecord {
  return {
    tenant: r.tenant as string,
    workflow: r.workflow as string,
    version: r.version as string,
    runId: r.run_id as string,
    status: r.status as Status,
    leaseOwner: r.lease_owner as string | null,
    leaseExpires: num(r.lease_expires),
    createdAt: Number(r.created_at),
    updatedAt: Number(r.updated_at),
    error: r.error as string | null,
  };
}

/**
 * Usage and events are telemetry: a corrupted value reads as missing instead of making the
 * step (or the run report) unreadable, so it can never block a resume. Step outputs are not
 * parsed leniently: they are checked against their hash and raise IntegrityError.
 */
export function parseUsage(v: unknown): Usage | null {
  if (!v) return null;
  try {
    const u = JSON.parse(v as string) as unknown;
    return u && typeof u === "object" && !Array.isArray(u)
      ? (u as Usage)
      : null;
  } catch {
    return null;
  }
}

export function parseEvent(body: unknown): CrukxEvent[] {
  try {
    const e = JSON.parse(body as string) as unknown;
    return e && typeof e === "object" && "type" in e ? [e as CrukxEvent] : [];
  } catch {
    return [];
  }
}

/**
 * Step outputs are stored in plain text, so new state is private to its owner: the directory
 * is created 0700 and the file 0600 (SQLite creates its -wal and -shm files with the file's
 * mode). Existing directories and files keep their permissions. No effect on Windows, where
 * the folder's ACLs apply.
 */
function createPrivately(path: string) {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  try {
    closeSync(openSync(path, "wx", 0o600));
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
  }
}

export function toStep(r: Row): StepRecord {
  return {
    name: r.name as string,
    status: r.status as Status,
    inputHash: r.input_hash as string,
    sideEffect: r.side_effect as SideEffectPolicy | null,
    output: r.output as string | null,
    outputHash: r.output_hash as string | null,
    error: r.error as string | null,
    attempts: Number(r.attempts),
    durationMs: num(r.duration_ms),
    usage: parseUsage(r.usage),
    startedAt: Number(r.started_at),
    finishedAt: num(r.finished_at),
    fatal: Boolean(Number(r.fatal ?? 0)),
  };
}

export function toCompletedClaim(r: Row): IdempotencyClaim {
  return {
    status: "completed",
    runId: r.run_id as string,
    output: r.output as string,
    outputHash: r.output_hash as string,
    durationMs: num(r.duration_ms),
    usage: parseUsage(r.usage),
    startedAt: Number(r.started_at),
    finishedAt: num(r.finished_at),
  };
}
