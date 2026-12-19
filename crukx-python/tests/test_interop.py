"""Python and the TypeScript SDK share one state database: same canonical JSON, hashes,
idempotency keys, schema and event shapes. These run real Node processes against the built
TypeScript SDK (``pnpm build``); they are skipped when it is not built."""

from __future__ import annotations

import json
import random
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from crukx import Crukx, canonicalize, sha256

SDK = Path(__file__).resolve().parents[2] / "packages" / "sdk" / "dist" / "index.js"
pytestmark = pytest.mark.skipif(
    not SDK.exists() or shutil.which("node") is None, reason="TypeScript SDK not built"
)


def node(code: str) -> str:
    """Run an ES module in Node with ``crukx`` bound to the built TypeScript SDK."""
    script = f"import * as crukx from {json.dumps(SDK.as_uri())};\n{code}"
    r = subprocess.run(
        ["node", "--input-type=module", "-e", script], capture_output=True, text=True
    )
    assert r.returncode == 0, r.stderr
    return r.stdout.strip()


def test_canonical_json_is_byte_identical_to_node() -> None:
    rng = random.Random(7)
    floats = [rng.uniform(-1e3, 1e3) for _ in range(200)]
    floats += [10.0**e * rng.random() for e in range(-30, 30)]
    floats += [
        1.0,
        -1.0,
        0.0,
        -0.0,
        0.1,
        1e21,
        1e-7,
        123456789012345.6,
        5e-324,
        1.7976931348623157e308,
    ]
    values: list[Any] = [
        *floats,
        {"temperature": 1.0, "top_p": 0.95, "n": None, "seed": 2**53 - 1},
        {"￿": 1, "\U0001f600": 2, "a": [1, 2.5, None, True, False, "x"]},
        'quote" backslash\\ \b\f\n\r\t \x00\x1f \x7f \u2028 é 😀',
        [[], {}, [{}], {"": ""}],
    ]
    out = node(
        f"const vs = {json.dumps(values)};"
        " for (const v of vs) console.log(JSON.stringify(crukx.canonicalize(v)));"
    )
    # Split on "\n" only: splitlines() also splits on U+2028, which a value contains.
    expected = [json.loads(line) for line in out.split("\n")]
    assert [canonicalize(v) for v in values] == expected


def test_node_resumes_a_python_run_and_python_resumes_a_node_run(tmp_path: Path) -> None:
    db = str(tmp_path / "state.db")
    steps = """
      const calls = [];
      const run = (fail) => c.workflow("pipeline", { runId: "r1" }, async (ctx) => {
        const a = await ctx.step("a", { input: { model: "m", temperature: 1.0 } }, () => {
          calls.push("a"); return { text: "draft", score: 0.5 };
        });
        return ctx.step("b", { input: a }, () => {
          calls.push("b"); if (fail) throw new Error("b failed"); return a.text + "!";
        });
      });
    """
    # Python executes "a", then "b" fails.
    py_calls: list[str] = []
    c = Crukx({"dbPath": db})

    def pipeline(ctx: Any, fail: bool) -> Any:
        a = ctx.step(
            "a",
            {"input": {"model": "m", "temperature": 1.0}},
            lambda s: py_calls.append("a") or {"text": "draft", "score": 0.5},
        )

        def b(s: Any) -> str:
            py_calls.append("b")
            if fail:
                raise RuntimeError("b failed")
            return a["text"] + "!"

        return ctx.step("b", {"input": a}, b)

    with pytest.raises(RuntimeError):
        c.workflow("pipeline", {"runId": "r1"}, lambda ctx: pipeline(ctx, True))
    c.close()
    # Node resumes: "a" is reused from Python's record (same input hash, verified output hash).
    out = node(
        f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});{steps}"
        " console.log(JSON.stringify([await run(false), calls]));"
    )
    assert json.loads(out) == ["draft!", ["b"]]
    assert py_calls == ["a", "b"]

    # And back: Node records a second run, Python reuses all of it.
    node(
        f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});"
        + steps.replace('"r1"', '"r2"')
        + " await run(false);"
    )
    c = Crukx({"dbPath": db})
    py_calls.clear()
    assert c.workflow("pipeline", {"runId": "r2"}, lambda ctx: pipeline(ctx, False)) == "draft!"
    assert py_calls == []
    # Node can read the events Python wrote, in the TypeScript shape.
    events = json.loads(
        node(
            f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});"
            ' const r = await c.getRun("pipeline", "r1");'
            " console.log(JSON.stringify(r.events.map((e) => [e.type, e.runId, e.step ?? null])));"
        )
    )
    assert ["step.executed", "r1", "a"] in events
    assert ["step.failed", "r1", "b"] in events


def test_idempotency_keys_are_shared_with_node(tmp_path: Path) -> None:
    db = str(tmp_path / "state.db")
    provider_keys: list[str] = []
    c = Crukx({"dbPath": db, "tenant": "acme"})
    c.workflow(
        "checkout",
        {"runId": "py"},
        lambda ctx: ctx.step(
            "charge",
            {"input": {"amount": 4200}, "idempotency_key": "charge:o1"},
            lambda s: provider_keys.append(s.idempotency_key) or {"id": "ch_1"},
        ),
    )
    c.close()
    # A Node run with the same key gets Python's recorded charge, and would have sent the
    # provider the same idempotency key.
    out = json.loads(
        node(
            f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)}, tenant: 'acme' }});"
            " let called = false, key;"
            ' const r = await c.workflow("checkout", { runId: "js" }, (ctx) =>'
            '   ctx.step("charge", { input: { amount: 4200 }, idempotencyKey: "charge:o1" },'
            "     () => { called = true; return null; }));"
            ' await c.workflow("probe", { runId: "p" }, (ctx) =>'
            '   ctx.step("x", { idempotencyKey: "charge:o1-probe" },'
            "     (s) => { key = s.idempotencyKey; }));"
            " console.log(JSON.stringify([r, called, key]));"
        )
    )
    assert out[0] == {"id": "ch_1"}
    assert out[1] is False
    assert out[2] == sha256(canonicalize(["acme", "idempotencyKey", "charge:o1-probe"]))[:32]
    assert provider_keys == [sha256(canonicalize(["acme", "idempotencyKey", "charge:o1"]))[:32]]


def test_step_sizes_match_node(tmp_path: Path) -> None:
    db = str(tmp_path / "state.db")
    step = {"input": {"prompt": "héllo", "n": 1.0}, "version": "2"}
    c = Crukx({"dbPath": db})
    c.workflow("w", {"runId": "py"}, lambda ctx: ctx.step("a", step, lambda s: ["é", 1.5, None]))
    c.workflow("w", {"runId": "py"}, lambda ctx: ctx.step("a", step, lambda s: None))
    c.close()
    node(
        f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});"
        ' await c.workflow("w", { runId: "js" }, (ctx) =>'
        f"  ctx.step('a', {json.dumps(step)}, () => ['é', 1.5, null]));"
    )
    sizes = json.loads(
        node(
            f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});"
            " const out = [];"
            ' for (const id of ["py", "js"]) {'
            '   const r = await c.getRun("w", id);'
            "   out.push([r.steps[0].outputBytes, r.events.filter((e) => e.step).map("
            "     (e) => [e.type, e.inputBytes ?? null, e.outputBytes ?? null])]);"
            " }"
            " console.log(JSON.stringify(out));"
        )
    )
    expected = [
        ["step.executed", 49, 25],
        ["step.reused", None, 25],
    ]
    assert sizes == [[25, expected], [25, expected[:1]]]
    report = Crukx({"dbPath": db}).get_run("w", "py")
    assert report is not None
    assert report["steps"][0]["output_bytes"] == 25


def test_python_reuses_a_step_node_recorded_under_its_old_name(tmp_path: Path) -> None:
    db = str(tmp_path / "state.db")
    node(
        f"const c = new crukx.Crukx({{ dbPath: {json.dumps(db)} }});"
        ' await c.workflow("w", { runId: "r" }, (ctx) =>'
        '   ctx.step("summary", { input: 1 }, () => "n"));'
    )
    c = Crukx({"dbPath": db})
    out = c.workflow(
        "w",
        {"runId": "r"},
        lambda ctx: ctx.step(
            "summarize", {"input": 1, "previous_names": ["summary"]}, lambda s: "p"
        ),
    )
    assert out == "n"


if __name__ == "__main__":  # pragma: no cover
    sys.exit(pytest.main([__file__, "-v"]))
