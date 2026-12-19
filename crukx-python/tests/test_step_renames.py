"""Renaming a step with previous_names: same behaviour as the TypeScript SDK's previousNames."""

from __future__ import annotations

import time
import warnings
from typing import Any

import pytest

from crukx import Crukx, FatalStepError, InvalidArgumentError, SideEffectUncertainError


def test_previous_names_reuse_the_old_record() -> None:
    events: list[dict[str, Any]] = []
    c = Crukx({"dbPath": ":memory:", "onEvent": events.append})
    calls: list[int] = []
    c.workflow(
        "wf",
        {"runId": "r"},
        lambda ctx: ctx.step("summary", {"input": 1}, lambda s: calls.append(1)),
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for _ in range(2):
            c.workflow(
                "wf",
                {"runId": "r"},
                lambda ctx: ctx.step(
                    "summarize",
                    {"input": 1, "previous_names": ["summary"]},
                    lambda s: calls.append(2),
                ),
            )
    assert calls == [1]
    reused = [e for e in events if e["type"] == "step.reused"]
    assert reused[0]["renamedFrom"] == "summary"
    assert "renamedFrom" not in reused[1]


def test_an_undeclared_rename_warns() -> None:
    c = Crukx({"dbPath": ":memory:"})

    def run(name: str) -> None:
        c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step(name, {"input": 1}, lambda s: 1))

    run("summary")
    with pytest.warns(UserWarning, match=r'add previous_names: \["summary"\]'):
        run("summarize")


def test_renamed_side_effect_stays_uncertain_and_keeps_its_key() -> None:
    c = Crukx({"dbPath": ":memory:"})
    keys: list[str] = []

    def slow(s: Any) -> None:
        keys.append(s.idempotency_key)
        time.sleep(0.2)

    with pytest.raises(Exception, match="did not complete"):
        c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step("send", {"side_effect": "reuse-result", "timeout_ms": 10}, slow),
        )

    def renamed(dedup: bool) -> Any:
        return c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step(
                "send-email",
                {
                    "side_effect": "reuse-result",
                    "external_dedup": dedup,
                    "previous_names": ["send"],
                },
                lambda s: keys.append(s.idempotency_key) or "sent",
            ),
        )

    with pytest.raises(SideEffectUncertainError):
        renamed(False)
    assert renamed(True) == "sent"
    assert len(keys) == 2 and keys[0] == keys[1]


def test_renamed_fatal_step_and_bad_names() -> None:
    c = Crukx({"dbPath": ":memory:"})

    def boom(s: Any) -> None:
        raise FatalStepError("parse", "not a PDF")

    with pytest.raises(FatalStepError):
        c.workflow("wf", {"runId": "r"}, lambda ctx: ctx.step("parse", {}, boom))
    with pytest.raises(FatalStepError) as e:
        c.workflow(
            "wf",
            {"runId": "r"},
            lambda ctx: ctx.step("parse-pdf", {"previous_names": ["parse"]}, lambda s: 1),
        )
    assert e.value.message == 'step "parse-pdf" failed fatally: not a PDF'
    for bad in (["a"], ["", "b"], ["b", "b"], "b"):
        with pytest.raises(InvalidArgumentError):
            c.workflow(
                "wf",
                {"runId": "x"},
                lambda ctx, bad=bad: ctx.step("a", {"previous_names": bad}, lambda s: 1),
            )
