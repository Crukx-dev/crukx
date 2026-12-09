import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { LeaseLostError, RunInProgressError } from "./errors.js";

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
        usage: Usage | null;
      }
    | {
        type: "step.failed";
        step: string;
        usage: Usage | null;
        attempt: number;
        durationMs: number;
        error: string;
      }
    | {
        type: "step.reused";
        step: string;
        /** Run the result came from: this run, or the `forkFrom` run. */
        fromRunId: string;
        avoided: { durationMs: number | null; usage: Usage | null };
      }
  );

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
  /** Atomically record a completed step: status, output and output hash together. */
  completeStep(
    key: RunKey,
    owner: string,
    name: string,
    output: string,
    outputHash: string,
    durationMs: number,
    usage: Usage | null,
  ): Promise<void>;
  failStep(
    key: RunKey,
    owner: string,
    name: string,
    error: string,
    durationMs: number,
    usage: Usage | null,
  ): Promise<void>;
  /** Copy a completed step from another run (forkFrom). */
  copyStep(key: RunKey, owner: string, step: StepRecord): Promise<void>;
  recordEvent(event: CrukxEvent): Promise<void>;
  listEvents(key: RunKey): Promise<CrukxEvent[]>;
  close(): void;
}

const SCHEMA_VERSION = 1;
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
      if (user_version !== SCHEMA_VERSION) {
        this.#db.close();
        throw new Error(
          `${path} is not a Crukx state db for this SDK (schema v${user_version}, expected v${SCHEMA_VERSION})`,
        );
      }
      return;
    }
    if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true });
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
        throw new Error(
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
          `SELECT * FROM steps WHERE ${KEY_WHERE} ORDER BY started_at, name`,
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
             attempts = steps.attempts + 1, started_at = excluded.started_at, finished_at = NULL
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
  ) {
    this.#fenced(key, owner, () => {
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
  ) {
    this.#fenced(key, owner, () => {
      this.#db
        .prepare(
          `UPDATE steps SET status = 'failed', error = ?, duration_ms = ?, usage = ?, finished_at = ?
           WHERE ${KEY_WHERE} AND name = ? AND status = 'running'`,
        )
        .run(
          error,
          durationMs,
          usage && JSON.stringify(usage),
          Date.now(),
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
           VALUES (?, ?, ?, ?, ?, 'completed', ?, NULL, ?, ?, NULL, 0, ?, ?, ?, ?)`,
        )
        .run(
          ...k(key),
          s.name,
          s.inputHash,
          s.output,
          s.outputHash,
          s.durationMs,
          s.usage && JSON.stringify(s.usage),
          s.startedAt,
          s.finishedAt,
        );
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
    ).map((r) => JSON.parse(r.body) as CrukxEvent);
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
    usage: r.usage ? (JSON.parse(r.usage as string) as Usage) : null,
    startedAt: Number(r.started_at),
    finishedAt: num(r.finished_at),
  };
}
