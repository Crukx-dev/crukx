"""Tests for the Crukx Python client.

Uses an in-memory SQLite database by default so tests are hermetic.
"""

from __future__ import annotations

import sqlite3
import threading
import time

import pytest

from crukx import (
    Crukx,
    DuplicateStepError,
    FatalStepError,
    IdempotencyConflictError,
    InvalidArgumentError,
    NonSerializableError,
    RunInProgressError,
    StepTimeoutError,
)


def test_runs_steps_and_returns_result() -> None:
    c = Crukx({"dbPath": ":memory:"})
    result = c.workflow("wf", {"runId": "r1"}, lambda ctx: ctx.step("a", {}, lambda s: 1) + 1)
    assert result == 2
    rep = c.get_run("wf", "r1")
    assert rep is not None
    assert rep["run"]["status"] == "completed"
    assert rep["run"]["lease_owner"] is None
    assert [(s["name"], s["status"]) for s in rep["steps"]] == [("a", "completed")]


def test_returns_same_shape_on_first_and_reuse() -> None:
    c = Crukx({"dbPath": ":memory:"})

    def wf() -> dict:
        return c.workflow(
            "wf", {"runId": "r1"}, lambda ctx: ctx.step("a", {}, lambda s: {"x": None, "y": 1})
        )

    first = wf()
    second = wf()
    # None is JSON null and is kept, as Node keeps null (only JS `undefined` is dropped).
    assert first == {"x": None, "y": 1}
    assert second == first


def test_rejects_invalid_arguments() -> None:
    c = Crukx({"dbPath": ":memory:"})
    with pytest.raises(InvalidArgumentError):
        c.workflow("", {"runId": "r"}, lambda ctx: 1)
    with pytest.raises(InvalidArgumentError):
        c.workflow("wf", {"runId": ""}, lambda ctx: 1)
    with pytest.raises(InvalidArgumentError):
        c.workflow(
            "wf", {"runId": "r"}, lambda ctx: ctx.step("a", {"side_effect": "maybe"}, lambda s: 1)
        )  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError):
        Crukx({"tenant": ""})


def test_rejects_duplicate_step_names() -> None:
    c = Crukx({"dbPath": ":memory:"})
    with pytest.raises(DuplicateStepError):
        c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: (ctx.step("a", {}, lambda s: 1), ctx.step("a", {}, lambda s: 2)),
        )


def test_marks_step_failed_when_output_not_json() -> None:
    import datetime

    c = Crukx({"dbPath": ":memory:"})
    with pytest.raises(NonSerializableError):
        c.workflow(
            "wf", {"runId": "r"}, lambda ctx: ctx.step("a", {}, lambda s: datetime.datetime.now())
        )
    rep = c.get_run("wf", "r")
    assert rep is not None
    assert rep["steps"][0]["status"] == "failed"
    assert rep["run"]["status"] == "failed"


def test_reuses_completed_step_with_identical_input() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def wf() -> int:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step(
                "a", {"input": {"p": "x", "model": "m1"}}, lambda s: calls.append("a") or 1
            ),
        )

    wf()
    wf()
    assert calls == ["a"]


def test_changed_input_invalidates() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def wf(inp: dict) -> int:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step("a", {"input": inp}, lambda s: calls.append("a") or 1),
        )

    wf({"p": "x"})
    wf({"p": "y"})
    assert calls == ["a", "a"]


def test_changed_step_version_invalidates() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def wf(version: str) -> int:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step("a", {"version": version}, lambda s: calls.append("a") or 1),
        )

    wf("1")
    wf("2")
    assert calls == ["a", "a"]


def test_re_executes_a_step_that_failed_before() -> None:
    c = Crukx({"dbPath": ":memory:"})
    n = 0

    def step_fn(s):
        nonlocal n
        n += 1
        if s.attempt == 1:
            raise RuntimeError("timeout")
        return s.attempt

    def wf() -> int:
        return c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {}, step_fn))

    with pytest.raises(RuntimeError, match="timeout"):
        wf()
    rep = c.get_run("wf", "r")
    assert rep is not None
    assert rep["steps"][0]["status"] == "failed"
    assert rep["steps"][0]["error"] == "RuntimeError: timeout"
    assert wf() == 2
    assert n == 2


def test_reuse_result_not_repeated() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def wf() -> str:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step(
                "email", {"side_effect": "reuse-result"}, lambda s: calls.append("email") or "sent"
            ),
        )

    wf()
    wf()
    assert calls == ["email"]


def test_execute_again_always_executes() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def wf() -> int:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step(
                "ping", {"side_effect": "execute-again"}, lambda s: calls.append("ping") or 1
            ),
        )

    wf()
    wf()
    assert calls == ["ping", "ping"]


def test_fatal_step_not_re_executed_on_resume() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def step_fn(s):
        calls.append(f"attempt:{s.attempt}")
        raise FatalStepError("a", ValueError("bad config"))

    def wf() -> int:
        return c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {}, step_fn))

    with pytest.raises(FatalStepError):
        wf()
    assert calls == ["attempt:1"]
    rep = c.get_run("wf", "r")
    assert rep is not None
    assert rep["steps"][0]["status"] == "failed"
    assert rep["steps"][0]["fatal"] is True
    assert "bad config" in rep["steps"][0]["error"]

    # Resume: fn not called again; fatal error re-thrown.
    with pytest.raises(FatalStepError):
        wf()
    assert calls == ["attempt:1"]


def test_non_failed_step_re_executed_on_resume() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls: list = []

    def step_fn(s):
        calls.append(f"attempt:{s.attempt}")
        if s.attempt == 1:
            raise RuntimeError("transient")
        return s.attempt

    def wf() -> int:
        return c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("a", {}, step_fn))

    with pytest.raises(RuntimeError, match="transient"):
        wf()
    assert calls == ["attempt:1"]
    assert wf() == 2
    assert calls == ["attempt:1", "attempt:2"]


def test_hung_step_marked_failed_does_not_block_resume() -> None:
    c = Crukx({"dbPath": ":memory:"})
    calls = 0

    def hang(s) -> int:
        nonlocal calls
        calls += 1
        # block longer than the 50 ms timeout; Python cannot interrupt a running
        # thread, so the timeout error surfaces once fn returns (see TS SDK).
        time.sleep(2)
        return 1

    def wf() -> int:
        return c.workflow(
            "wf", {"runId": "r"}, lambda ctx: ctx.step("hang", {"timeout_ms": 50}, hang)
        )

    with pytest.raises(StepTimeoutError):
        wf()
    assert calls == 1
    rep = c.get_run("wf", "r")
    assert rep is not None
    assert rep["steps"][0]["status"] == "failed"
    assert "did not complete within" in rep["steps"][0]["error"]


def test_step_completing_before_timeout_unaffected() -> None:
    c = Crukx({"dbPath": ":memory:"})
    result = c.workflow(
        "wf", {"runId": "r"}, lambda ctx: ctx.step("fast", {"timeout_ms": 5000}, lambda s: 42)
    )
    assert result == 42
    rep = c.get_run("wf", "r")
    assert rep is not None
    assert rep["steps"][0]["status"] == "completed"


def test_second_concurrent_execution_refused() -> None:
    c = Crukx({"dbPath": ":memory:"})
    gate = threading.Event()
    started = threading.Event()
    result_holder = {}

    def first_flow(ctx):
        started.set()
        gate.wait()
        return 1

    def run_first():
        result_holder["v"] = c.workflow("wf", {"runId": "r"}, first_flow)

    t1 = threading.Thread(target=run_first)
    t1.start()
    assert started.wait(timeout=5)
    with pytest.raises(RunInProgressError):
        c.workflow("wf", {"runId": "r"}, lambda ctx: 2)
    gate.set()
    t1.join(timeout=10)
    assert result_holder.get("v") == 1


def test_purge_completed_runs_older_than() -> None:
    import tempfile

    path = f"{tempfile.mkdtemp(prefix='crukx-py-')}/state.db"
    c = Crukx({"dbPath": path, "retentionDays": 1})

    def done(run_id: str) -> None:
        c.workflow("wf", {"runId": run_id}, lambda ctx: ctx.step("s", {}, lambda s: run_id))

    done("old")
    done("recent")
    db = sqlite3.connect(path)
    db.execute(
        "UPDATE runs SET updated_at = ? WHERE run_id = ?",
        (int(time.time() * 1000) - 2 * 86400000, "old"),
    )
    db.commit()
    db.close()
    done("r3")

    assert c.get_run("wf", "old") is None
    assert c.get_run("wf", "recent") is not None
    assert c.get_run("wf", "r3") is not None


def test_never_touches_running_runs() -> None:
    import tempfile

    path = f"{tempfile.mkdtemp(prefix='crukx-py-')}/state.db"
    c = Crukx({"dbPath": path, "retentionDays": 1})
    db = sqlite3.connect(path)
    now = int(time.time() * 1000)
    db.execute(
        "INSERT INTO runs VALUES ('default','wf','0','stale','running','otherhost:1:x',?,0,0,NULL)",
        (now - 2 * 86400000,),
    )
    db.execute(
        "INSERT INTO steps (tenant,workflow,version,run_id,name,status,input_hash,"
        "side_effect,attempts,started_at)"
        " VALUES ('default','wf','0','stale','charge','running','x','reuse-result',1,0)",
    )
    db.commit()
    db.close()
    c.workflow("wf", {"runId": "r1"}, lambda ctx: ctx.step("s", {}, lambda s: 1))
    rep = c.get_run("wf", "stale")
    assert rep is not None
    assert rep["run"]["status"] == "running"


def test_idempotency_key_conflict_on_changed_input() -> None:
    c = Crukx({"dbPath": ":memory:"})
    counter = {"n": 0}

    def charge(amount: int) -> int:
        return c.workflow(
            "checkout",
            {"runId": f"r{amount}"},
            lambda ctx: ctx.step(
                "charge",
                {"input": {"amount": amount}, "idempotency_key": "charge:o1"},
                lambda s: counter.__setitem__("n", counter["n"] + 1) or amount,
            ),
        )

    assert charge(100) == 100
    assert counter["n"] == 1
    # Same key, different input -> conflict, fn not called again.
    with pytest.raises(IdempotencyConflictError):
        charge(200)
    assert counter["n"] == 1


def test_idempotency_key_reuse_across_runs() -> None:
    c = Crukx({"dbPath": ":memory:"})
    counter = {"n": 0}

    def charge(amount: int) -> int:
        return c.workflow(
            "checkout",
            {"runId": f"r{amount}"},
            lambda ctx: ctx.step(
                "charge",
                {"input": {"amount": amount}, "idempotency_key": "charge:o1"},
                lambda s: counter.__setitem__("n", counter["n"] + 1) or amount,
            ),
        )

    # First run completes the effect.
    assert charge(100) == 100
    assert counter["n"] == 1
    # A different run with the same key and same input reuses the result.
    assert charge(100) == 100
    assert counter["n"] == 1
