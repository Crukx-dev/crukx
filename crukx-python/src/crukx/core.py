"""Crukx durable workflow engine for Python.

Mirrors the TypeScript SDK's ``Crukx`` class: completed steps survive crashes and are reused,
not recomputed. Uses the same SQLite schema, canonical JSON, hashes, idempotency keys and event
shapes as the TypeScript SDK, so Python and Node can share one state database.
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import math
import os
import socket
import threading
import time
import uuid
import warnings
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
#: Same upper bound as the TypeScript SDK (Node's setTimeout limit).
MAX_TIMEOUT_MS = 2**31 - 1
_DAY_MS = 24 * 60 * 60 * 1000

#: Usage fields that are summed across ``report_usage`` calls, by their stored (TS) names.
_SUMMED = ("inputTokens", "outputTokens", "costUsd")
#: Python spellings accepted by ``report_usage``; stored under the TypeScript names.
_USAGE_ALIASES = {
    "input_tokens": "inputTokens",
    "output_tokens": "outputTokens",
    "cost_usd": "costUsd",
}


def _read(path: str, link: bool = False) -> str:
    try:
        if link:
            return os.readlink(path).strip()
        with open(path) as fh:
            return fh.read().strip()
    except OSError:
        return ""


def _machine_id() -> str:
    """Same identity as the TS SDK: hostname / boot id / PID namespace."""
    return "/".join(
        [
            socket.gethostname().replace(":", "_"),
            _read("/proc/sys/kernel/random/boot_id"),
            "".join(ch for ch in _read("/proc/self/ns/pid", link=True) if ch.isdigit()),
        ]
    )


_MACHINE = _machine_id()


def _is_owner_dead(owner: str) -> bool:
    """A lease owner on this machine and PID namespace whose process is gone can be taken over."""
    # On Windows, os.kill(pid, 0) terminates the process instead of probing it.
    if os.name == "nt":
        return False
    parts = owner.split(":")
    if len(parts) < 2 or parts[0] != _MACHINE:
        return False
    try:
        pid = int(parts[1])
    except ValueError:
        return False
    if pid <= 0 or pid == os.getpid():
        return False
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        return True
    except OSError:
        return False


def _now() -> int:
    return int(time.time() * 1000)


def _message(exc: BaseException) -> str:
    if isinstance(exc, (NonSerializableError, FatalStepError)):
        return exc.message
    return f"{type(exc).__name__}: {exc}"


def _limit(what: str, value: Any) -> float | None:
    """A retention option: None or 0 disables it; otherwise a positive finite number."""
    if value is None or (value == 0 and not isinstance(value, bool)):
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise InvalidArgumentError(f"{what} must be a positive number, or 0 to disable")
    return float(value)


class StepContext:
    """Passed to a step's fn."""

    def __init__(self, attempt: int, idempotency_key: str) -> None:
        #: 1 on the first execution of this step in this run, 2 on the next, ...
        self.attempt = attempt
        #: Pass to APIs that deduplicate by idempotency key; same value as the TypeScript SDK's.
        self.idempotency_key = idempotency_key
        #: Set when the step times out (``timeout_ms``). Check it to stop work early.
        self.cancelled = threading.Event()
        self._usage: dict[str, Any] | None = None

    def report_usage(self, usage: dict[str, Any]) -> None:
        """Report provider usage. Token counts and cost are summed; model/provider replaced."""
        incoming = {_USAGE_ALIASES.get(k, k): v for k, v in usage.items() if v is not None}
        if self._usage is None:
            self._usage = incoming
            return
        for k, v in incoming.items():
            if k in _SUMMED:
                self._usage[k] = (self._usage.get(k) or 0) + v
            else:
                self._usage[k] = v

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
        self._retention_days = _limit("retentionDays", options.get("retentionDays"))
        self._max_size_bytes = _limit("maxSizeBytes", options.get("maxSizeBytes"))
        store = store or options.get("store")
        db_path = options.get("dbPath") or os.environ.get("CRUKX_DB") or ".crukx/state.db"
        self._store: Store = store or Store(db_path)
        self._on_event = options.get("onEvent")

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

        # Before taking the lease, so compaction never delays the heartbeat. Only completed runs
        # are deleted; maintenance failures are logged and never fail the workflow.
        try:
            self._evict()
        except Exception as exc:
            print(f"[crukx] retention failed: {exc}")

        owner = f"{_MACHINE}:{os.getpid()}:{uuid.uuid4()}"
        self._store.acquire_run(key, owner, LEASE_TTL_MS, _is_owner_dead)
        ctx = WorkflowContext(self, key, owner, set(), fork_key)

        # One heartbeat per execution: workflows run concurrently on one Crukx (threads).
        stop = threading.Event()
        heartbeat = threading.Thread(target=self._renew_loop, args=(key, owner, stop), daemon=True)
        heartbeat.start()
        try:
            self._emit(self._event(key, "run.started"))
            result = fn(ctx)
            self._store.finish_run(key, owner, "completed")
            self._emit(self._event(key, "run.completed"))
            return result
        except Exception as exc:
            error = _message(exc)
            # The lease may be lost; the run then stays "running", never reported completed.
            with contextlib.suppress(Exception):
                self._store.finish_run(key, owner, "failed", error)
            self._emit(self._event(key, "run.failed", error=error))
            raise
        finally:
            stop.set()
            heartbeat.join(timeout=1.0)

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
            "steps": [
                {**step, "output_bytes": None if step["output"] is None else _bytes(step["output"])}
                for step in self._store.list_steps(key)
            ],
            "events": self._store.list_events(key),
        }

    def close(self) -> None:
        self._store.close()

    # ---- internals ----

    def _renew_loop(self, key: dict[str, str], owner: str, stop: threading.Event) -> None:
        while not stop.wait(LEASE_TTL_MS / 3000.0):
            with contextlib.suppress(Exception):
                self._store.renew_lease(key, owner, LEASE_TTL_MS)

    def _evict(self) -> None:
        store = self._store
        if self._retention_days:
            store.purge_completed_runs_older_than(self._tenant, int(self._retention_days * _DAY_MS))
        cap = self._max_size_bytes
        if not cap:
            return
        evicted = 0
        while store.used_bytes() > cap and store.evict_oldest_completed_run(self._tenant):
            evicted += 1
        if evicted:
            store.compact()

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
        if idem_key is not None and (not isinstance(idem_key, str) or idem_key == ""):
            raise InvalidArgumentError(f'step "{name}": idempotency_key must be a non-empty string')
        external_dedup = options.get("external_dedup", False)
        if not isinstance(external_dedup, bool):
            raise InvalidArgumentError(f'step "{name}": external_dedup must be a bool')
        declared = options.get("side_effect")
        if declared not in (None, "reuse-result", "execute-again"):
            raise InvalidArgumentError(
                f'step "{name}": side_effect must be "reuse-result" or "execute-again"'
            )
        if idem_key is not None and declared == "execute-again":
            raise InvalidArgumentError(
                f'step "{name}": idempotency_key makes the effect happen once; '
                'it cannot be "execute-again"'
            )
        side_effect = "reuse-result" if idem_key is not None else declared
        if external_dedup and side_effect != "reuse-result":
            raise InvalidArgumentError(
                f'step "{name}": external_dedup needs side_effect "reuse-result" '
                "or an idempotency_key"
            )
        timeout_ms = options.get("timeout_ms") or 0
        if (
            isinstance(timeout_ms, bool)
            or not isinstance(timeout_ms, (int, float))
            or not 0 <= timeout_ms <= MAX_TIMEOUT_MS
        ):
            raise InvalidArgumentError(
                f'step "{name}": timeout_ms must be between 0 and {MAX_TIMEOUT_MS}'
            )

        input_json = _input_json(options.get("input"), options.get("version"))
        input_hash = sha256(input_json)
        input_bytes = _bytes(input_json)

        previous_names = options.get("previous_names") or []
        if (
            not isinstance(previous_names, (list, tuple))
            or any(not isinstance(n, str) or n in ("", name) for n in previous_names)
            or len(set(previous_names)) != len(previous_names)
        ):
            raise InvalidArgumentError(
                f'step "{name}": previous_names must be distinct non-empty strings '
                "other than its name"
            )
        # The record of this step: under its name, or else under the newest old name with one.
        prev = self._store.get_step(key, name)
        renamed_from: str | None = None
        for old in [] if prev is not None else previous_names:
            old_rec = self._store.get_step(key, old)
            if old_rec is not None:
                prev, renamed_from = {**old_rec, "name": name}, old
                break
        # A poison-pill step is not re-executed with the same input and version: the recorded
        # error is re-raised. Changing either (a fix) lets it execute again.
        if (
            prev is not None
            and prev.get("status") == "failed"
            and prev.get("fatal")
            and prev.get("input_hash") == input_hash
        ):
            recorded = FatalStepError.recorded(renamed_from or name, prev.get("error") or "")
            raise recorded if renamed_from is None else FatalStepError(name, recorded.cause)
        if prev is not None and side_effect != "execute-again":
            if prev.get("status") == "completed" and prev.get("input_hash") == input_hash:
                if renamed_from is not None:
                    self._verify(prev)
                    self._store.copy_step(key, owner, prev)
                return self._reuse(key, prev, key["run_id"], renamed_from)
            if (
                prev.get("status") == "running"
                and side_effect == "reuse-result"
                and not external_dedup
            ):
                raise SideEffectUncertainError(name)
        if prev is None and fork_key is not None and side_effect is None:
            for source in [name, *previous_names]:
                found = self._store.get_step(fork_key, source)
                if found is None:
                    continue
                if (
                    found.get("status") == "completed"
                    and found.get("input_hash") == input_hash
                    and found.get("side_effect") is None
                ):
                    src = {**found, "name": name}
                    self._verify(src)
                    self._store.copy_step(key, owner, src)
                    return self._reuse(
                        key, src, fork_key["run_id"], None if source == name else source
                    )
                break
        # A keyed step is found by its key, and an "execute-again" one runs anyway.
        if prev is None and idem_key is None and side_effect != "execute-again":
            self._warn_undeclared_rename(key, seen, name, input_hash)

        if idem_key is not None:
            claim = self._store.claim_idempotency_key(
                key,
                owner,
                name,
                idem_key,
                input_hash,
                {"take_over": external_dedup, "is_owner_dead": _is_owner_dead},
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
        # The original name, so a renamed step keeps the key providers saw.
        key_name = previous_names[-1] if previous_names else name
        s = StepContext(attempt, _step_idempotency_key(key, key_name, input_hash, idem_key))

        t0 = time.monotonic()
        ran = False
        timed_out = False
        try:
            try:
                value = _call(fn, s, timeout_ms)
            except _TimedOut:
                timed_out = True
                s.cancelled.set()
                raise StepTimeoutError(name, timeout_ms) from None
            ran = True
            output = canonicalize({"value": value})
        except Exception as exc:
            duration_ms = round((time.monotonic() - t0) * 1000)
            error = _message(exc)
            is_fatal = isinstance(exc, FatalStepError) or getattr(exc, "code", None) == "FATAL_STEP"
            # A "reuse-result" effect happened if fn returned (its result just could not be
            # stored), and may still happen if it timed out (fn keeps running). Leave the step
            # "running" and its key held, so a rerun raises SideEffectUncertainError instead of
            # repeating the effect.
            if not ((ran or timed_out) and side_effect == "reuse-result"):
                self._store.fail_step(
                    key, owner, name, error, duration_ms, s.usage, idem_key, is_fatal
                )
            self._emit(
                self._event(
                    key,
                    "step.failed",
                    step=name,
                    attempt=attempt,
                    durationMs=duration_ms,
                    inputBytes=input_bytes,
                    error=error,
                    usage=s.usage,
                )
            )
            raise
        duration_ms = round((time.monotonic() - t0) * 1000)
        self._store.complete_step(
            key, owner, name, output, sha256(output), duration_ms, s.usage, idem_key
        )
        self._emit(
            self._event(
                key,
                "step.executed",
                step=name,
                attempt=attempt,
                durationMs=duration_ms,
                inputBytes=input_bytes,
                outputBytes=_bytes(output),
                usage=s.usage,
            )
        )
        return _value(output)

    def _warn_undeclared_rename(
        self, key: dict[str, str], seen: set[str], name: str, input_hash: str
    ) -> None:
        """Probably a renamed step: say so, since a silent rename repeats the work."""
        try:
            orphans = [
                s["name"]
                for s in self._store.list_steps(key)
                if s["status"] == "completed"
                and s["input_hash"] == input_hash
                and s["name"] not in seen
            ]
        except Exception:
            return
        if orphans:
            names = ", ".join(json.dumps(n) for n in orphans)
            warnings.warn(
                f'step "{name}" executes, but run "{key["run_id"]}" has a completed step with '
                f"the same input that this execution has not called: {names}. If you renamed "
                f"it, add previous_names: [{names}] to reuse its result.",
                stacklevel=4,
            )

    def _reuse(
        self,
        key: dict[str, str],
        rec: dict[str, Any],
        from_run_id: str,
        renamed_from: str | None = None,
    ) -> Any:
        output = self._verify(rec)
        renamed = {} if renamed_from is None else {"renamedFrom": renamed_from}
        self._emit(
            self._event(
                key,
                "step.reused",
                step=rec["name"],
                fromRunId=from_run_id,
                **renamed,
                outputBytes=_bytes(output),
                avoided={"durationMs": rec.get("duration_ms"), "usage": rec.get("usage")},
            )
        )
        return _value(output)

    def _verify(self, rec: dict[str, Any]) -> str:
        output: str | None = rec.get("output")
        output_hash: str | None = rec.get("output_hash")
        if output is None or output_hash is None or sha256(output) != output_hash:
            raise IntegrityError(rec["name"])
        return output

    @staticmethod
    def _event(key: dict[str, str], type_: str, **fields: Any) -> dict[str, Any]:
        """An event in the TypeScript SDK's shape, so both read each other's history."""
        return {
            "tenant": key["tenant"],
            "workflow": key["workflow"],
            "version": key["version"],
            "runId": key["run_id"],
            "at": _now(),
            "type": type_,
            **fields,
        }

    def _emit(self, event: dict[str, Any]) -> None:
        """Telemetry never changes a workflow's outcome: failures here are logged, not raised."""
        try:
            self._store.record_event(event)
        except Exception as exc:
            print(f"[crukx] failed to record event {event.get('type')}: {exc}")
        try:
            if self._on_event:
                self._on_event(event)
        except Exception as exc:
            print(f"[crukx] onEvent handler raised: {exc}")


class _TimedOut(Exception):
    pass


def _call(fn: Callable[[StepContext], Any], s: StepContext, timeout_ms: float) -> Any:
    """Call fn, or raise _TimedOut after ``timeout_ms`` (0: never) while fn keeps running.

    Python cannot stop a thread: fn runs in a daemon thread and its late result is discarded.
    Check ``s.cancelled`` in long-running fns.
    """
    if not timeout_ms:
        return fn(s)
    box: dict[str, Any] = {}
    done = threading.Event()
    context = contextvars.copy_context()

    def run() -> None:
        try:
            box["value"] = context.run(fn, s)
        except BaseException as exc:  # re-raised in the caller's thread
            box["error"] = exc
        finally:
            done.set()

    threading.Thread(target=run, daemon=True, name="crukx-step").start()
    if not done.wait(timeout_ms / 1000.0):
        raise _TimedOut()
    if "error" in box:
        raise box["error"]
    return box["value"]


def _input_json(input_: Any, version: Any) -> str:
    """As the TS SDK: ``canonicalize({ input, version })``, hashed to key the step. An unset
    field is ``undefined`` there and so left out, not written as null."""
    wrapper = {k: v for k, v in (("input", input_), ("version", version)) if v is not None}
    return canonicalize(wrapper)


def _bytes(text: str) -> int:
    return len(text.encode("utf-8", "surrogatepass"))


def _value(output: str) -> Any:
    """The value of a stored ``{"value": ...}`` envelope. A Node step that returned nothing
    stored ``{}`` (undefined): that is None here."""
    return json.loads(output).get("value")


def _step_idempotency_key(
    key: dict[str, str], name: str, input_hash: str, idem_key: str | None
) -> str:
    """Same derivation as the TypeScript SDK, so both send providers the same key."""
    if idem_key is not None:
        payload = [key["tenant"], "idempotencyKey", idem_key]
    else:
        payload = [key["tenant"], key["workflow"], key["version"], key["run_id"], name, input_hash]
    return sha256(canonicalize(payload))[:32]
