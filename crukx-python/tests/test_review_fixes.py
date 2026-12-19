"""Regression tests for bugs found in review; each failed before its fix."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from crukx import (
    Crukx,
    FatalStepError,
    IdempotencyKeyInUseError,
    InvalidArgumentError,
    NonSerializableError,
    SideEffectUncertainError,
    StepTimeoutError,
    canonicalize,
    core,
)


def charge_run(c: Crukx, run_id: str, n: dict[str, int], **opts: Any) -> Any:
    def effect(s: Any) -> str:
        n["calls"] += 1
        return "charged"

    return c.workflow(
        "checkout",
        {"runId": run_id},
        lambda ctx: ctx.step("charge", {"input": {"a": 1}, "idempotency_key": "k", **opts}, effect),
    )


def test_completed_key_is_reused_by_another_run() -> None:
    c = Crukx({"dbPath": ":memory:"})
    n = {"calls": 0}
    assert charge_run(c, "r1", n) == "charged"
    assert charge_run(c, "r2", n) == "charged"
    assert n["calls"] == 1
    events = c.get_run("checkout", "r2")["events"]  # type: ignore[index]
    assert {"type": "step.reused", "fromRunId": "r1"}.items() <= events[1].items()


def test_a_live_key_holder_is_never_taken_over(tmp_path: Path) -> None:
    c = Crukx({"dbPath": str(tmp_path / "s.db")})
    entered, gate = threading.Event(), threading.Event()
    calls = []

    def slow(s: Any) -> str:
        calls.append(1)
        entered.set()
        gate.wait(5)
        return "charged"

    def run(run_id: str) -> Any:
        return c.workflow(
            "wf",
            {"runId": run_id},
            lambda ctx: ctx.step("charge", {"idempotency_key": "k", "external_dedup": True}, slow),
        )

    t = threading.Thread(target=run, args=("r1",))
    t.start()
    assert entered.wait(5)
    with pytest.raises(IdempotencyKeyInUseError, match='run "r1"'):
        run("r2")
    gate.set()
    t.join()
    assert calls == [1]


def test_forking_copies_a_step() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls = []
    for run_id, fork in (("main", None), ("alt", "main")):
        opts = {"runId": run_id, **({"forkFrom": fork} if fork else {})}
        c.workflow(
            "wf", opts, lambda ctx: ctx.step("a", {"input": 1}, lambda s: calls.append(1) or 5)
        )
    assert calls == [1]


def test_timeout_fires_while_fn_still_hangs() -> None:
    c = Crukx({"dbPath": ":memory:"})
    seen: list[Any] = []

    def hang(s: Any) -> None:
        seen.append(s)
        time.sleep(1)

    t0 = time.monotonic()
    with pytest.raises(StepTimeoutError):
        c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("h", {"timeout_ms": 50}, hang))
    assert time.monotonic() - t0 < 0.5
    assert seen[0].cancelled.is_set()
    assert c.get_run("wf", "r")["steps"][0]["status"] == "failed"  # type: ignore[index]


def test_a_timed_out_side_effect_is_not_repeated() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls = []

    def slow_charge(s: Any) -> str:
        calls.append(1)
        time.sleep(0.2)
        return "charged"

    def run(dedup: bool) -> Any:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step(
                "charge",
                {"side_effect": "reuse-result", "external_dedup": dedup, "timeout_ms": 30},
                slow_charge,
            ),
        )

    with pytest.raises(StepTimeoutError):
        run(False)
    time.sleep(0.3)  # the first charge lands after the timeout
    with pytest.raises(SideEffectUncertainError):
        run(False)
    assert calls == [1]


@pytest.mark.parametrize("bad", [-1, 2**31, float("inf"), float("nan"), "100", True])
def test_timeout_is_validated(bad: Any) -> None:
    c = Crukx({"dbPath": ":memory:"})
    with pytest.raises(InvalidArgumentError):
        c.workflow(
            "wf", {"runId": "r"}, lambda ctx: ctx.step("a", {"timeout_ms": bad}, lambda s: 1)
        )


def test_a_fixed_poison_pill_runs_again_and_keeps_its_message() -> None:
    c = Crukx({"dbPath": ":memory:"})

    def run(version: str, fail: bool) -> Any:
        def fn(s: Any) -> str:
            if fail:
                raise FatalStepError("a", "bad config")
            return "ok"

        return c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {"version": version}, fn))

    with pytest.raises(FatalStepError):
        run("1", True)
    with pytest.raises(FatalStepError) as again:
        run("1", False)
    assert again.value.message == 'step "a" failed fatally: bad config'
    assert run("2", False) == "ok"


def test_report_usage_sums_counts_and_replaces_labels() -> None:
    c = Crukx({"dbPath": ":memory:"})

    def fn(s: Any) -> int:
        s.report_usage({"model": "gpt-x", "input_tokens": 1, "costUsd": 0.5})
        s.report_usage({"model": "gpt-x", "inputTokens": 2, "cost_usd": 0.25})
        return 1

    c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {}, fn))
    usage = c.get_run("wf", "r")["steps"][0]["usage"]  # type: ignore[index]
    assert usage == {"model": "gpt-x", "inputTokens": 3, "costUsd": 0.75}


def test_retention_zero_disables_and_bad_values_are_refused() -> None:
    c = Crukx({"dbPath": ":memory:", "retentionDays": 0, "maxSizeBytes": 0})
    c.workflow("wf", {"runId": "a"}, lambda ctx: 1)
    time.sleep(0.01)
    c.workflow("wf", {"runId": "b"}, lambda ctx: 1)
    assert c.get_run("wf", "a") is not None
    for bad in ({"retentionDays": -1}, {"maxSizeBytes": float("inf")}, {"retentionDays": "7"}):
        with pytest.raises(InvalidArgumentError):
            Crukx({"dbPath": ":memory:", **bad})


def test_concurrent_workflows_keep_their_own_heartbeats(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(core, "LEASE_TTL_MS", 300)
    c = Crukx({"dbPath": ":memory:"})
    renewed: list[str] = []
    real = c._store.renew_lease
    monkeypatch.setattr(
        c._store, "renew_lease", lambda k, o, t: renewed.append(k["run_id"]) or real(k, o, t)
    )
    gate = threading.Event()
    t = threading.Thread(
        target=lambda: c.workflow("wf", {"runId": "long"}, lambda ctx: gate.wait(2))
    )
    t.start()
    time.sleep(0.05)
    c.workflow("wf", {"runId": "short"}, lambda ctx: 1)  # must not stop "long"'s heartbeat
    renewed.clear()
    time.sleep(0.4)
    gate.set()
    t.join()
    assert "long" in renewed


def test_cycles_and_unsafe_integers_are_refused() -> None:
    cyc: dict[str, Any] = {}
    cyc["self"] = cyc
    with pytest.raises(NonSerializableError, match="circular"):
        canonicalize(cyc)
    shared = {"x": 1}
    assert canonicalize({"a": shared, "b": shared}) == '{"a":{"x":1},"b":{"x":1}}'
    with pytest.raises(NonSerializableError, match="2\\*\\*53"):
        canonicalize(2**53)


def test_concurrent_processes_migrate_a_new_file_once(tmp_path: Path) -> None:
    import subprocess
    import sys

    db = str(tmp_path / "fresh.db")
    code = f"from crukx import Crukx; Crukx({{'dbPath': {db!r}}}).close()"
    procs = [
        subprocess.Popen([sys.executable, "-c", code], stderr=subprocess.PIPE) for _ in range(6)
    ]
    errors = [p.communicate()[1].decode() for p in procs]
    assert [p.returncode for p in procs] == [0] * 6, errors


def test_step_sizes_are_recorded() -> None:
    events: list[dict[str, Any]] = []
    c = Crukx({"dbPath": ":memory:", "onEvent": events.append})

    def fail(s: Any) -> None:
        raise RuntimeError("boom")

    c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {"input": {"n": 1}}, lambda s: "é"))
    with pytest.raises(RuntimeError):
        c.workflow("wf", {"runId": "r2"}, lambda ctx: ctx.step("b", {"input": [1, 2]}, fail))
    executed = next(e for e in events if e["type"] == "step.executed")
    assert (executed["inputBytes"], executed["outputBytes"]) == (17, 14)
    failed = next(e for e in events if e["type"] == "step.failed")
    assert failed["inputBytes"] == 15 and "outputBytes" not in failed
    assert c.get_run("wf", "r")["steps"][0]["output_bytes"] == 14  # type: ignore[index]
    assert c.get_run("wf", "r2")["steps"][0]["output_bytes"] is None  # type: ignore[index]


def test_steps_are_listed_in_execution_order_within_one_millisecond(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import crukx.store as store

    monkeypatch.setattr(store, "_now", lambda: 1_800_000_000_000)
    c = Crukx({"dbPath": ":memory:"})

    def wf(ctx: Any) -> None:
        for name in ("zeta", "alpha", "mid"):
            ctx.step(name, {}, lambda s: 1)

    c.workflow("wf", {"runId": "r"}, wf)
    steps = c.get_run("wf", "r")["steps"]  # type: ignore[index]
    assert [s["name"] for s in steps] == ["zeta", "alpha", "mid"]


def test_damaged_usage_and_events_never_block_a_resume(tmp_path: Path) -> None:
    import sqlite3

    db = str(tmp_path / "s.db")
    calls: list[int] = []

    def step(s: Any) -> str:
        calls.append(1)
        s.report_usage({"inputTokens": 5})
        return "real"

    def run() -> Any:
        c = Crukx({"dbPath": db})
        try:
            return c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {"input": 1}, step))
        finally:
            c.close()

    run()
    raw = sqlite3.connect(db)
    raw.execute("UPDATE steps SET usage = '{not json'")
    raw.execute("UPDATE events SET body = 'garbage' WHERE type = 'run.started'")
    raw.commit()
    raw.close()
    assert run() == "real"
    assert calls == [1]
    report = Crukx({"dbPath": db}).get_run("wf", "r")
    assert report is not None
    assert report["steps"][0]["usage"] is None
    assert [e["type"] for e in report["events"]].count("run.started") == 1


@pytest.mark.skipif(os.name == "nt", reason="POSIX permissions")
def test_new_state_is_private_and_existing_permissions_are_kept(tmp_path: Path) -> None:
    db = tmp_path / "fresh" / ".crukx" / "state.db"
    c = Crukx({"dbPath": str(db)})
    c.workflow("w", {"runId": "r"}, lambda ctx: ctx.step("s", {}, lambda s: "secret"))
    modes = {p.name: p.stat().st_mode & 0o777 for p in db.parent.iterdir()}
    c.close()
    assert db.parent.stat().st_mode & 0o777 == 0o700
    assert modes["state.db"] == 0o600
    assert all(m == 0o600 for m in modes.values()), modes

    shared = tmp_path / "shared.db"
    shared.touch(mode=0o640)
    shared.chmod(0o640)
    Crukx({"dbPath": str(shared)}).close()
    assert shared.stat().st_mode & 0o777 == 0o640
