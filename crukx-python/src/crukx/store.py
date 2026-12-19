"""SQLite storage for Crukx durable workflows.

Mirrors the TypeScript SDK's ``SqliteStore`` and uses the same on-disk
schema (version 3), so Python and Node programs can share a single
``.crukx/state.db`` file.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from typing import Any, TypeVar, cast

from .errors import CrukxError, LeaseLostError, RunInProgressError

T = TypeVar("T")

SCHEMA_VERSION = 3
BUSY_MS = 5000

MIGRATIONS: dict[int, str] = {
    1: """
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
    """,
    2: """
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
    """,
    3: """
    ALTER TABLE steps ADD COLUMN fatal INTEGER NOT NULL DEFAULT 0;
    """,
}

KEY_WHERE = "tenant = ? AND workflow = ? AND version = ? AND run_id = ?"


def _key_args(key: dict[str, str]) -> tuple[str, str, str, str]:
    return (key["tenant"], key["workflow"], key["version"], key["run_id"])


def _now() -> int:
    return int(time.time() * 1000)


def _json(value: dict[str, Any] | None) -> str | None:
    return json.dumps(value) if value is not None else None


def _parse_json(value: str | None) -> dict[str, Any] | None:
    """Usage is telemetry: a corrupted value reads as missing, never blocking a resume."""
    if not value:
        return None
    try:
        parsed = json.loads(value)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _parse_events(bodies: list[str]) -> list[dict[str, Any]]:
    """Events are telemetry too: an unreadable row is skipped."""
    events = []
    for body in bodies:
        try:
            event = json.loads(body)
        except ValueError:
            continue
        if isinstance(event, dict) and "type" in event:
            events.append(event)
    return events


def _create_privately(path: str) -> None:
    """Step outputs are stored in plain text, so new state is private to its owner: the
    directory is created 0700 and the file 0600 (SQLite gives its -wal and -shm files the
    file's mode). Existing directories and files keep their permissions."""
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, mode=0o700, exist_ok=True)
    with contextlib.suppress(FileExistsError):
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))


class Store:
    """Persistence for runs, steps and events. All writes are fenced on the lease owner."""

    def __init__(self, path: str) -> None:
        if path != ":memory:":
            _create_privately(path)
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        # Columns by name: positional indexes silently break when a query or schema changes.
        self._db.row_factory = sqlite3.Row
        # One connection is shared by every thread of this process (workflows, heartbeats):
        # without this lock one thread's statement could land inside another's transaction.
        self._lock = threading.RLock()
        self._db.execute(f"PRAGMA busy_timeout = {BUSY_MS}")
        self._db.execute("PRAGMA synchronous = FULL")
        self._enable_wal()
        self._migrate()

    def _enable_wal(self) -> None:
        deadline = _now() / 1000.0 + BUSY_MS / 1000.0
        while True:
            try:
                self._db.execute("PRAGMA journal_mode = WAL")
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or _now() / 1000.0 > deadline:
                    self._db.close()
                    raise
                time.sleep(0.01)

    def _migrate(self) -> None:
        # In one write transaction, so processes opening a new file together migrate it once.
        # (executescript would COMMIT first, so statements are run one by one.)
        def migrate() -> None:
            current = int(self._db.execute("PRAGMA user_version").fetchone()[0])
            if current > SCHEMA_VERSION:
                raise CrukxError(
                    "SCHEMA_TOO_NEW",
                    f"state db schema v{current} is newer than this SDK (v{SCHEMA_VERSION})",
                )
            for version in range(current + 1, SCHEMA_VERSION + 1):
                for statement in MIGRATIONS[version].split(";"):
                    if statement.strip():
                        self._db.execute(statement)
                self._db.execute(f"PRAGMA user_version = {version}")

        try:
            self._tx(migrate)
        except Exception:
            self._db.close()
            raise

    def _tx(self, fn: Callable[[], T]) -> T:
        """BEGIN IMMEDIATE takes the write lock first, so check-then-write is race-free."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                result = fn()
                self._db.execute("COMMIT")
                return result
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def _one(self, sql: str, args: tuple[Any, ...] = ()) -> Any:
        with self._lock:
            return self._db.execute(sql, args).fetchone()

    def _all(self, sql: str, args: tuple[Any, ...] = ()) -> list[Any]:
        with self._lock:
            return self._db.execute(sql, args).fetchall()

    def _fenced(self, key: dict[str, str], owner: str, fn: Callable[[], T]) -> T:
        return self._tx(lambda: self._fenced_tx(key, owner, fn))

    def _fenced_tx(self, key: dict[str, str], owner: str, fn: Callable[[], T]) -> T:
        row = self._db.execute(
            f"SELECT lease_owner FROM runs WHERE {KEY_WHERE}", _key_args(key)
        ).fetchone()
        if row is None or row["lease_owner"] != owner:
            raise LeaseLostError(key["run_id"])
        return fn()

    # ---- public API ----

    def acquire_run(
        self,
        key: dict[str, str],
        owner: str,
        ttl_ms: int,
        is_owner_dead: Callable[[str], bool],
    ) -> dict[str, Any]:
        now = _now()
        return self._tx(lambda: self._acquire_run_tx(key, owner, ttl_ms, now, is_owner_dead))

    def _acquire_run_tx(
        self,
        key: dict[str, str],
        owner: str,
        ttl_ms: int,
        now: int,
        is_owner_dead: Callable[[str], bool],
    ) -> dict[str, Any]:
        row = self._db.execute(f"SELECT * FROM runs WHERE {KEY_WHERE}", _key_args(key)).fetchone()
        if row is not None:
            holder = row["lease_owner"]
            lease_expires = row["lease_expires"]
            if (
                holder is not None
                and holder != owner
                and lease_expires is not None
                and lease_expires > now
                and not is_owner_dead(holder)
            ):
                raise RunInProgressError(key["run_id"], holder)
            self._db.execute(
                f"""UPDATE runs
                    SET status = 'running', lease_owner = ?, lease_expires = ?,
                        updated_at = ?, error = NULL
                    WHERE {KEY_WHERE}""",
                (owner, now + ttl_ms, now, *_key_args(key)),
            )
        else:
            self._db.execute(
                """INSERT INTO runs
                   (tenant, workflow, version, run_id, status, lease_owner, lease_expires,
                    created_at, updated_at)
                   VALUES (?, ?, ?, ?, 'running', ?, ?, ?, ?)""",
                (*_key_args(key), owner, now + ttl_ms, now, now),
            )
        return self._to_run(
            self._db.execute(f"SELECT * FROM runs WHERE {KEY_WHERE}", _key_args(key)).fetchone()
        )

    def renew_lease(self, key: dict[str, str], owner: str, ttl_ms: int) -> bool:
        with self._lock:
            cur = self._db.execute(
                f"UPDATE runs SET lease_expires = ? WHERE {KEY_WHERE} AND lease_owner = ?",
                (_now() + ttl_ms, *_key_args(key), owner),
            )
            return cur.rowcount == 1

    def finish_run(
        self,
        key: dict[str, str],
        owner: str,
        status: str,
        error: str | None = None,
    ) -> None:
        self._fenced(
            key,
            owner,
            lambda: self._db.execute(
                f"""UPDATE runs
                    SET status = ?, error = ?, lease_owner = NULL, lease_expires = NULL,
                        updated_at = ?
                    WHERE {KEY_WHERE}""",
                (status, error, _now(), *_key_args(key)),
            ),
        )

    def get_run(self, key: dict[str, str]) -> dict[str, Any] | None:
        row = self._one(f"SELECT * FROM runs WHERE {KEY_WHERE}", _key_args(key))
        return self._to_run(row) if row else None

    def get_step(self, key: dict[str, str], name: str) -> dict[str, Any] | None:
        row = self._one(
            f"SELECT * FROM steps WHERE {KEY_WHERE} AND name = ?", (*_key_args(key), name)
        )
        return self._to_step(row) if row else None

    def list_steps(self, key: dict[str, str]) -> list[dict[str, Any]]:
        rows = self._all(
            f"SELECT * FROM steps WHERE {KEY_WHERE} ORDER BY started_at, rowid", _key_args(key)
        )
        return [self._to_step(r) for r in rows]

    def start_step(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        input_hash: str,
        side_effect: str | None,
    ) -> int:
        return self._fenced(
            key, owner, lambda: self._start_step_tx(key, owner, name, input_hash, side_effect)
        )

    def _start_step_tx(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        input_hash: str,
        side_effect: str | None,
    ) -> int:
        now = _now()
        cur = self._db.execute(
            """INSERT INTO steps
                (tenant, workflow, version, run_id, name, status, input_hash, side_effect,
                 attempts, started_at)
                VALUES (?, ?, ?, ?, ?, 'running', ?, ?, 1, ?)
                ON CONFLICT (tenant, workflow, version, run_id, name) DO UPDATE SET
                  status = 'running', input_hash = excluded.input_hash,
                  side_effect = excluded.side_effect, output = NULL, output_hash = NULL,
                  error = NULL, duration_ms = NULL, usage = NULL, fatal = 0,
                  attempts = steps.attempts + 1, started_at = excluded.started_at,
                  finished_at = NULL
                RETURNING attempts""",
            (*_key_args(key), name, input_hash, side_effect, now),
        )
        return int(cur.fetchone()[0])

    def complete_step(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        output: str,
        output_hash: str,
        duration_ms: int,
        usage: dict[str, Any] | None,
        idempotency_key: str | None = None,
    ) -> None:
        self._fenced(
            key,
            owner,
            lambda: self._complete_step_tx(
                key, owner, name, output, output_hash, duration_ms, usage, idempotency_key
            ),
        )

    def _complete_step_tx(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        output: str,
        output_hash: str,
        duration_ms: int,
        usage: dict[str, Any] | None,
        idempotency_key: str | None,
    ) -> None:
        now = _now()
        if idempotency_key is not None:
            cur = self._db.execute(
                """UPDATE idempotency_keys
                   SET status = 'completed', output = ?, output_hash = ?,
                       duration_ms = ?, usage = ?, finished_at = ?
                   WHERE tenant = ? AND key = ? AND owner = ? AND status = 'running'""",
                (
                    output,
                    output_hash,
                    duration_ms,
                    _json(usage),
                    now,
                    key["tenant"],
                    idempotency_key,
                    owner,
                ),
            )
            if cur.rowcount != 1:
                raise LeaseLostError(key["run_id"])
        cur = self._db.execute(
            f"""UPDATE steps
                SET status = 'completed', output = ?, output_hash = ?,
                    duration_ms = ?, usage = ?, finished_at = ?
                WHERE {KEY_WHERE} AND name = ? AND status = 'running'""",
            (output, output_hash, duration_ms, _json(usage), now, *_key_args(key), name),
        )
        if cur.rowcount != 1:
            raise LeaseLostError(key["run_id"])

    def fail_step(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        error: str,
        duration_ms: int,
        usage: dict[str, Any] | None,
        idempotency_key: str | None = None,
        fatal: bool = False,
    ) -> None:
        self._fenced(
            key,
            owner,
            lambda: self._fail_step_tx(
                key, owner, name, error, duration_ms, usage, idempotency_key, fatal
            ),
        )

    def _fail_step_tx(
        self,
        key: dict[str, str],
        owner: str,
        name: str,
        error: str,
        duration_ms: int,
        usage: dict[str, Any] | None,
        idempotency_key: str | None,
        fatal: bool,
    ) -> None:
        now = _now()
        if idempotency_key is not None:
            self._db.execute(
                """DELETE FROM idempotency_keys
                   WHERE tenant = ? AND key = ? AND owner = ? AND status = 'running'""",
                (key["tenant"], idempotency_key, owner),
            )
        self._db.execute(
            f"""UPDATE steps
                SET status = 'failed', error = ?, duration_ms = ?, usage = ?,
                    finished_at = ?, fatal = ?
                WHERE {KEY_WHERE} AND name = ? AND status = 'running'""",
            (error, duration_ms, _json(usage), now, 1 if fatal else 0, *_key_args(key), name),
        )

    def copy_step(self, key: dict[str, str], owner: str, step: dict[str, Any]) -> None:
        self._fenced(
            key,
            owner,
            lambda: self._db.execute(
                """INSERT OR REPLACE INTO steps
                    (tenant, workflow, version, run_id, name, status, input_hash, side_effect,
                     output, output_hash, error, attempts, duration_ms, usage,
                     started_at, finished_at, fatal)
                    VALUES (?, ?, ?, ?, ?, 'completed', ?, ?, ?, ?, NULL, 0, ?, ?, ?, ?, 0)""",
                (
                    *_key_args(key),
                    step["name"],
                    step["input_hash"],
                    step["side_effect"],
                    step["output"],
                    step["output_hash"],
                    step.get("duration_ms"),
                    _json(step.get("usage")),
                    step["started_at"],
                    step["finished_at"],
                ),
            ),
        )

    def claim_idempotency_key(
        self,
        key: dict[str, str],
        owner: str,
        step: str,
        idempotency_key: str,
        input_hash: str,
        options: dict[str, Any],
    ) -> dict[str, Any]:
        take_over = bool(options.get("take_over", False))
        is_owner_dead_fn: Callable[[str], bool] = options.get("is_owner_dead") or (lambda o: False)
        now = _now()
        return self._fenced(
            key,
            owner,
            lambda: self._claim_tx(
                key,
                owner,
                step,
                idempotency_key,
                input_hash,
                take_over,
                is_owner_dead_fn,
                now,
            ),
        )

    def _claim_tx(
        self,
        key: dict[str, str],
        owner: str,
        step: str,
        idempotency_key: str,
        input_hash: str,
        take_over: bool,
        is_owner_dead: Callable[[str], bool] | None,
        now: int,
    ) -> dict[str, Any]:
        is_owner_dead_fn: Callable[[str], bool] = is_owner_dead or (lambda o: False)
        row = self._db.execute(
            "SELECT * FROM idempotency_keys WHERE tenant = ? AND key = ?",
            (key["tenant"], idempotency_key),
        ).fetchone()
        if row is None:
            self._db.execute(
                """INSERT INTO idempotency_keys
                   (tenant, key, input_hash, status, owner, workflow, version, run_id,
                    step, attempts, started_at)
                   VALUES (?, ?, ?, 'running', ?, ?, ?, ?, ?, 1, ?)""",
                (
                    key["tenant"],
                    idempotency_key,
                    input_hash,
                    owner,
                    key["workflow"],
                    key["version"],
                    key["run_id"],
                    step,
                    now,
                ),
            )
            return {"status": "claimed"}
        if row["input_hash"] != input_hash:
            return {"status": "conflict"}
        row_run_id = row["run_id"]
        if row["status"] == "completed":
            return self._to_completed_claim(row)
        holder = row["owner"]
        run = self._db.execute(
            f"SELECT lease_owner, lease_expires FROM runs WHERE {KEY_WHERE}",
            (row["tenant"], row["workflow"], row["version"], row["run_id"]),
        ).fetchone()
        live = (
            run is not None
            and run["lease_owner"] == holder
            and run["lease_expires"] is not None
            and run["lease_expires"] > now
            and not is_owner_dead_fn(holder)
        )
        if live:
            return {"status": "in-use", "run_id": row_run_id}
        if not take_over:
            return {"status": "uncertain", "run_id": row_run_id}
        self._db.execute(
            """UPDATE idempotency_keys
               SET owner = ?, workflow = ?, version = ?, run_id = ?, step = ?,
                   attempts = attempts + 1, started_at = ?
               WHERE tenant = ? AND key = ?""",
            (
                owner,
                key["workflow"],
                key["version"],
                key["run_id"],
                step,
                now,
                key["tenant"],
                idempotency_key,
            ),
        )
        return {"status": "claimed"}

    def record_event(self, event: dict[str, Any]) -> None:
        """``event`` has the TypeScript SDK's shape (``runId``, ``durationMs``...), as stored."""
        with self._lock:
            self._db.execute(
                "INSERT INTO events (tenant, workflow, version, run_id, type, at, body)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    event["tenant"],
                    event["workflow"],
                    event["version"],
                    event["runId"],
                    event["type"],
                    event["at"],
                    json.dumps(event, separators=(",", ":")),
                ),
            )

    def list_events(self, key: dict[str, str]) -> list[dict[str, Any]]:
        rows = self._all(f"SELECT body FROM events WHERE {KEY_WHERE} ORDER BY id", _key_args(key))
        return _parse_events([r["body"] for r in rows])

    # ---- retention / size cap ----

    def purge_completed_runs_older_than(self, tenant: str, max_age_ms: int) -> int:
        cutoff = _now() - max_age_ms
        return self._tx(lambda: self._purge_tx(tenant, cutoff))

    def _purge_tx(self, tenant: str, cutoff: int) -> int:
        rows = self._db.execute(
            "SELECT tenant, workflow, version, run_id FROM runs"
            " WHERE tenant = ? AND status = 'completed' AND updated_at < ?",
            (tenant, cutoff),
        ).fetchall()
        purged = 0
        for row in rows:
            k = {"tenant": row[0], "workflow": row[1], "version": row[2], "run_id": row[3]}
            self._db.execute(f"DELETE FROM events WHERE {KEY_WHERE}", _key_args(k))
            self._db.execute(f"DELETE FROM steps WHERE {KEY_WHERE}", _key_args(k))
            self._db.execute(f"DELETE FROM runs WHERE {KEY_WHERE}", _key_args(k))
            purged += 1
        return purged

    def evict_oldest_completed_run(self, tenant: str) -> bool:
        return self._tx(lambda: self._evict_tx(tenant))

    def _evict_tx(self, tenant: str) -> bool:
        row = self._db.execute(
            "SELECT tenant, workflow, version, run_id FROM runs"
            " WHERE tenant = ? AND status = 'completed'"
            " ORDER BY updated_at, workflow, version, run_id LIMIT 1",
            (tenant,),
        ).fetchone()
        if row is None:
            return False
        k = {"tenant": row[0], "workflow": row[1], "version": row[2], "run_id": row[3]}
        self._db.execute(f"DELETE FROM events WHERE {KEY_WHERE}", _key_args(k))
        self._db.execute(f"DELETE FROM steps WHERE {KEY_WHERE}", _key_args(k))
        self._db.execute(f"DELETE FROM runs WHERE {KEY_WHERE}", _key_args(k))
        return True

    def used_bytes(self) -> int:
        """Bytes in used pages, not file size (which a WAL file inflates)."""
        page_count = self._one("PRAGMA page_count")[0]
        freelist = self._one("PRAGMA freelist_count")[0]
        page_size = self._one("PRAGMA page_size")[0]
        return cast(int, (page_count - freelist) * page_size)

    def compact(self) -> None:
        """VACUUM, then truncate the WAL. Skipped if another connection is busy."""
        with self._lock:
            try:
                self._db.execute("VACUUM")
                self._db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.OperationalError:
                pass

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # ---- helpers ----

    def _to_run(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "tenant": row["tenant"],
            "workflow": row["workflow"],
            "version": row["version"],
            "run_id": row["run_id"],
            "status": row["status"],
            "lease_owner": row["lease_owner"],
            "lease_expires": row["lease_expires"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "error": row["error"],
        }

    def _to_step(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "name": row["name"],
            "status": row["status"],
            "input_hash": row["input_hash"],
            "side_effect": row["side_effect"],
            "output": row["output"],
            "output_hash": row["output_hash"],
            "error": row["error"],
            "attempts": row["attempts"],
            "duration_ms": row["duration_ms"],
            "usage": _parse_json(row["usage"]),
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "fatal": bool(row["fatal"]),
        }

    def _to_completed_claim(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "status": "completed",
            "run_id": row["run_id"],
            "output": row["output"],
            "output_hash": row["output_hash"],
            "duration_ms": row["duration_ms"],
            "usage": _parse_json(row["usage"]),
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }
