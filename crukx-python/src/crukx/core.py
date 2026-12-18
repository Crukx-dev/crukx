"""Crukx durable workflow engine for Python.

Mirrors the TypeScript SDK's ``Crukx`` class: completed steps survive crashes
and are reused, not recomputed. Uses the same SQLite schema as the TS SDK so
Python and Node can share a single state database.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

from .errors import (
    DuplicateStepError,
    FatalStepError,
    IdempotencyConflictError,
    IdempotencyKeyInUseError,
    IntegrityError,
    InvalidArgumentError,
    NonSerializableError,
    SideEffectUncertainError,
    StepTimeoutError,
)
from .json import canonicalize, sha256
from .store import Store

LEASE_TTL_MS = 30_000


def _machine_id() -> str:
    """Identify this machine + PID namespace so a dead process's lease can be taken over."""
    try:
        import socket

        hostname = socket.gethostname()
    except OSError:
        hostname = "unknown"
    boot_id = ""
    pid_ns = ""
    try:
        with open("/proc/sys/kernel/random/boot_id", "r") as fh:
            boot_id = fh.read().strip()
    except OSError:
        pass
    try:
        with open("/proc/self/ns/pid", "r") as fh:
            pid_ns = "".join(ch for ch in fh.read() if ch.isdigit())
    except OSError:
        pass
    return "/".join([hostname.replace(":", "_"), boot_id, pid_ns])


def _is_owner_dead(owner: str, machine: str) -> bool:
    parts = owner.split(":")
    if len(parts) < 2:
        return False
    try:
        pid = int(parts[1])
    except ValueError:
        return False
    if parts[0] != machine or pid <= 0 or pid == os.getpid():
        return False
    try:
        os.kill(pid, 0)
        return False
    except OSError as exc:
        return exc.errno == 3  # ESRCH


def _now() -> int:
    return int(time.time() * 1000)


def _message(exc: BaseException) -> str:
    if isinstance(exc, NonSerializableError):
        return exc.message
    if isinstance(exc, Exception):
        return f"{type(exc).__name__}: {exc}"
    return str(exc)


class StepContext:
    def __init__(self, attempt: int, idempotency_key: str) -> None:
        self.attempt = attempt
        self.idempotency_key = idempotency_key
        self._usage: dict[str, Any] | None = None

    def report_usage(self, usage: dict[str, Any]) -> None:
        if self._usage is None:
            self._usage = dict(usage)
        else:
            for k, v in usage.items():
                if v is not None:
                    self._usage[k] = (self._usage.get(k) or 0) + v

    @property
    def usage(self) -> dict[str, Any] | None:
        return self._usage


class WorkflowContext:
    def __init__(
        self,
        crukx: Crukx,
        key: dict[str, str],
        owner: str,
        seen: set[str],
        fork_key: dict[str, str] | None = None,
    ) -> None:
        self._crukx = crukx
        self._key = key
        self._owner = owner
        self._seen = seen
        self._fork_key = fork_key
        self.workflow = key["workflow"]
        self.run_id = key["run_id"]
        self.version = key["version"]

    def step(
        self,
        name: str,
        options: dict[str, Any] | None,
        fn: Callable[[StepContext], Any],
    ) -> Any:
        return self._crukx._step(
            self._key, self._owner, self._seen, name, options or {}, fn, self._fork_key
        )


class Crukx:
    def __init__(
        self,
        options: dict[str, Any] | None = None,
        *,
        store: Store | None = None,
    ) -> None:
        options = options or {}
        tenant = options.get("tenant")
        if tenant is None:
            tenant = "default"
        if not isinstance(tenant, str) or tenant == "":
            raise InvalidArgumentError("tenant must be a non-empty string")
        self._tenant = tenant
        db_path = options.get("dbPath") or os.environ.get("CRUKX_DB") or ".crukx/state.db"
        self._store: Store = store or Store(db_path)
        self._on_event = options.get("onEvent")
        self._retention_days = options.get("retentionDays")
        self._max_size_bytes = options.get("maxSizeBytes")
        self._machine = _machine_id()
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

    # ---- public API ----

    def workflow(
        self,
        name: str,
        options: dict[str, Any],
        fn: Callable[[WorkflowContext], Any],
    ) -> Any:
        if not isinstance(name, str) or name == "":
            raise InvalidArgumentError("workflow name must be a non-empty string")
        run_id = options.get("runId") if options else None
        if not isinstance(run_id, str) or run_id == "":
            raise InvalidArgumentError("runId must be a non-empty string")
        key: dict[str, str] = {
            "tenant": self._tenant,
            "workflow": name,
            "version": str(options.get("version") or "0"),
            "run_id": run_id,
        }
        fork_from = options.get("forkFrom")
        fork_key: dict[str, str] | None = None
        if fork_from is not None:
            if not isinstance(fork_from, str) or fork_from == "":
                raise InvalidArgumentError("forkFrom must be a non-empty string")
            fork_key = {**key, "run_id": fork_from}

        owner = f"{self._machine}:{os.getpid()}:{uuid.uuid4()}"
        self._store.acquire_run(
            key, owner, LEASE_TTL_MS, lambda o: _is_owner_dead(o, self._machine)
        )
        seen: set[str] = set()
        ctx = WorkflowContext(self, key, owner, seen, fork_key)

        # Retention / size-cap maintenance on completed runs (never the current run).
        try:
            self._evict()
        except Exception as exc:  # telemetry never changes outcome
            print(f"[crukx] eviction failed: {exc}")

        self._heartbeat_stop.clear()
        self._heartbeat_thread = threading.Thread(
            target=self._renew_loop, args=(key, owner, LEASE_TTL_MS), daemon=True
        )
        self._heartbeat_thread.start()

        try:
            self._emit({**key, "at": _now(), "type": "run.started"})
            result = fn(ctx)
            self._store.finish_run(key, owner, "completed")
            self._emit({**key, "at": _now(), "type": "run.completed"})
            return result
        except Exception as exc:
            error = _message(exc)
            try:
                self._store.finish_run(key, owner, "failed", error)
            except Exception:
                pass
            self._emit({**key, "at": _now(), "type": "run.failed", "error": error})
            raise
        finally:
            self._heartbeat_stop.set()
            if self._heartbeat_thread is not None:
                self._heartbeat_thread.join(timeout=1.0)

    def get_run(self, workflow: str, run_id: str, version: str = "0") -> dict[str, Any] | None:
        key: dict[str, str] = {
            "tenant": self._tenant,
            "workflow": workflow,
            "version": version,
            "run_id": run_id,
        }
        run = self._store.get_run(key)
        if not run:
            return None
        return {
            "run": run,
            "steps": self._store.list_steps(key),
            "events": self._store.list_events(key),
        }

    def close(self) -> None:
        self._heartbeat_stop.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=1.0)
        self._store.close()

    # ---- internals ----

    def _renew_loop(self, key: dict[str, str], owner: str, ttl_ms: int) -> None:
        while not self._heartbeat_stop.is_set():
            try:
                self._store.renew_lease(key, owner, ttl_ms)
            except Exception:
                pass
            # Wait up to TTL/3, but wake early if stopped.
            self._heartbeat_stop.wait(ttl_ms / 3000.0)

    def _evict(self) -> None:
        if self._retention_days is None and self._max_size_bytes is None:
            return
        if self._retention_days is not None:
            max_age_ms = int(self._retention_days) * 24 * 60 * 60 * 1000
            self._store.purge_completed_runs_older_than(self._tenant, max_age_ms)
        if self._max_size_bytes is not None:
            while True:
                size = self._store.used_bytes()
                if size <= self._max_size_bytes:
                    break
                if not self._store.evict_oldest_completed_run(self._tenant):
                    break
            try:
                self._store.compact()
            except Exception:
                pass

    def _step(
        self,
        key: dict[str, str],
        owner: str,
        seen: set[str],
        name: str,
        options: dict[str, Any],
        fn: Callable[[StepContext], Any],
        fork_key: dict[str, str] | None,
    ) -> Any:
        if not isinstance(name, str) or name == "":
            raise InvalidArgumentError("step name must be a non-empty string")
        if not callable(fn):
            raise InvalidArgumentError(f'step "{name}": fn must be callable')
        if name in seen:
            raise DuplicateStepError(name)
        seen.add(name)

        idem_key = options.get("idempotency_key")
        if idem_key is not None:
            if not isinstance(idem_key, str) or idem_key == "":
                raise InvalidArgumentError(f'step "{name}": idempotency_key must be non-empty')
        external_dedup = bool(options.get("external_dedup", False))
        declared = options.get("side_effect")
        if declared not in (None, "reuse-result", "execute-again"):
            raise InvalidArgumentError(
                f'step "{name}": side_effect must be "reuse-result" or "execute-again"'
            )
        if idem_key is not None and declared == "execute-again":
            raise InvalidArgumentError(
                f'step "{name}": idempotency_key cannot be combined with side_effect "execute-again"'
            )
        side_effect = "reuse-result" if idem_key is not None else declared
        if external_dedup and side_effect != "reuse-result":
            raise InvalidArgumentError(
                f'step "{name}": external_dedup needs side_effect "reuse-result" or an idempotency_key'
            )
        timeout_ms = options.get("timeout_ms")
        if timeout_ms is not None:
            try:
                timeout_ms = int(timeout_ms)
            except (TypeError, ValueError):
                raise InvalidArgumentError(f'step "{name}": timeout_ms must be an integer')

        input_hash = sha256(
            canonicalize({"input": options.get("input"), "version": options.get("version")})
        )

        prev = self._store.get_step(key, name)
        # Fatal-step check: a poison-pill step is never re-executed on resume.
        if prev is not None and prev.get("status") == "failed" and prev.get("fatal"):
            raise FatalStepError(name, prev.get("error") or "unknown")
        if prev is not None and side_effect != "execute-again":
            if prev.get("status") == "completed" and prev.get("input_hash") == input_hash:
                return self._reuse(key, prev, key["run_id"])
            if (
                prev.get("status") == "running"
                and side_effect == "reuse-result"
                and not external_dedup
            ):
                raise SideEffectUncertainError(name)
        if prev is None and fork_key is not None and side_effect is None:
            src = self._store.get_step(fork_key, name)
            if (
                src is not None
                and src.get("status") == "completed"
                and src.get("input_hash") == input_hash
                and src.get("side_effect") is None
            ):
                self._verify(src)
                self._store.copy_step(key, owner, src)
                return self._reuse(key, src, fork_key["run_id"])

        if idem_key is not None:
            claim = self._store.claim_idempotency_key(
                key,
                owner,
                name,
                idem_key,
                input_hash,
                {
                    "take_over": external_dedup,
                    "is_owner_dead": lambda o: _is_owner_dead(o, self._machine),
                },
            )
            status = claim["status"]
            if status == "conflict":
                raise IdempotencyConflictError(name, idem_key)
            if status == "in-use":
                raise IdempotencyKeyInUseError(name, idem_key, claim["run_id"])
            if status == "uncertain":
                raise SideEffectUncertainError(name)
            if status == "completed":
                rec: dict[str, Any] = {
                    "name": name,
                    "status": "completed",
                    "input_hash": input_hash,
                    "side_effect": side_effect,
                    "output": claim["output"],
                    "output_hash": claim["output_hash"],
                    "error": None,
                    "attempts": 0,
                    "duration_ms": claim.get("duration_ms"),
                    "usage": claim.get("usage"),
                    "started_at": claim.get("started_at"),
                    "finished_at": claim.get("finished_at"),
                    "fatal": False,
                }
                self._verify(rec)
                self._store.copy_step(key, owner, rec)
                return self._reuse(key, rec, claim["run_id"])

        attempt = self._store.start_step(key, owner, name, input_hash, side_effect)
        step_ctx = StepContext(
            attempt,
            _step_idempotency_key(key, name, input_hash, idem_key),
        )

        t0 = time.time()
        output: str | None = None
        ran = False

        def run_fn() -> None:
            nonlocal ran, output
            value = fn(step_ctx)
            ran = True
            output = canonicalize({"value": value})

        try:
            self._run_with_timeout(name, timeout_ms, run_fn)
        except Exception as exc:
            duration_ms = int((time.time() - t0) * 1000)
            error = _message(exc)
            is_fatal = isinstance(exc, FatalStepError)
            if not (ran and side_effect == "reuse-result"):
                self._store.fail_step(
                    key,
                    owner,
                    name,
                    error,
                    duration_ms,
                    step_ctx.usage,
                    idem_key,
                    is_fatal,
                )
            self._emit(
                {
                    **key,
                    "at": _now(),
                    "type": "step.failed",
                    "step": name,
                    "attempt": attempt,
                    "duration_ms": duration_ms,
                    "error": error,
                    "usage": step_ctx.usage,
                }
            )
            raise
        duration_ms = int((time.time() - t0) * 1000)
        assert output is not None
        self._store.complete_step(
            key, owner, name, output, sha256(output), duration_ms, step_ctx.usage, idem_key
        )
        self._emit(
            {
                **key,
                "at": _now(),
                "type": "step.executed",
                "step": name,
                "attempt": attempt,
                "duration_ms": duration_ms,
                "usage": step_ctx.usage,
            }
        )
        assert output is not None
        return json.loads(output)["value"]

    def _run_with_timeout(self, name: str, timeout_ms: int | None, fn: Callable[[], None]) -> None:
        if not timeout_ms or timeout_ms <= 0:
            fn()
            return
        timer: threading.Timer | None = None
        error_holder: list[BaseException | None] = [None]

        def on_timeout() -> None:
            error_holder[0] = StepTimeoutError(name, timeout_ms)

        timer = threading.Timer(timeout_ms / 1000.0, on_timeout)
        timer.daemon = True
        timer.start()
        try:
            fn()
        finally:
            timer.cancel()
        if error_holder[0] is not None:
            raise error_holder[0]

    def _reuse(self, key: dict[str, str], rec: dict[str, Any], from_run_id: str) -> Any:
        output = self._verify(rec)
        self._emit(
            {
                **key,
                "at": _now(),
                "type": "step.reused",
                "step": rec["name"],
                "from_run_id": from_run_id,
                "avoided": {
                    "duration_ms": rec.get("duration_ms"),
                    "usage": rec.get("usage"),
                },
            }
        )
        return json.loads(output)["value"]

    def _verify(self, rec: dict[str, Any]) -> str:
        output: str | None = rec.get("output")
        output_hash: str | None = rec.get("output_hash")
        if output is None or output_hash is None or sha256(output) != output_hash:
            raise IntegrityError(rec["name"])
        return output

    def _emit(self, event: dict[str, Any]) -> None:
        try:
            self._store.record_event(event)
        except Exception as exc:
            print(f"[crukx] failed to record event: {event.get('type')}: {exc}")
        try:
            if self._on_event:
                self._on_event(event)
        except Exception as exc:
            print(f"[crukx] onEvent handler threw: {exc}")


def _step_idempotency_key(
    key: dict[str, str], name: str, input_hash: str, idem_key: str | None
) -> str:
    if idem_key is not None:
        payload = [key["tenant"], "idempotency_key", idem_key]
    else:
        payload = [
            key["tenant"],
            key["workflow"],
            key["version"],
            key["run_id"],
            name,
            input_hash,
        ]
    return sha256(canonicalize(payload))[:32]
