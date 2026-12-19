import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { Crukx } from "../../src/index.js";

const fixture = join(import.meta.dirname, "..", "fixtures", "research.mjs");

function run(dir: string, mode: string) {
  const r = spawnSync(
    process.execPath,
    [fixture, join(dir, "state.db"), join(dir, "counts"), mode],
    {
      encoding: "utf8",
    },
  );
  return { stdout: r.stdout.trim(), status: r.status, signal: r.signal };
}
const counts = (dir: string) =>
  readFileSync(join(dir, "counts"), "utf8").trim().split("\n");

describe("process crash recovery (Day 1 acceptance)", () => {
  it("step fails, process exits, rerun reuses completed steps", () => {
    const dir = mkdtempSync(join(tmpdir(), "crukx-"));
    const first = run(dir, "throw");
    expect(first.status).not.toBe(0);
    expect(first.stdout).toBe(
      [
        "Workflow started",
        "Step 1: completed",
        "Step 2: completed",
        "Step 3: failed",
      ].join("\n"),
    );

    const second = run(dir, "ok");
    expect(second.status).toBe(0);
    expect(second.stdout).toBe(
      [
        "Workflow started",
        "Step 1: reused",
        "Step 2: reused",
        "Step 3: completed",
        "Workflow completed",
      ].join("\n"),
    );
    // Real executions: 1 and 2 once each, 3 twice (failed, then succeeded).
    expect(counts(dir)).toEqual(["1", "2", "3", "3"]);
  });

  it("process SIGKILLed mid-step: lease is taken over at once, step re-executes, others reused", async () => {
    const dir = mkdtempSync(join(tmpdir(), "crukx-"));
    const first = run(dir, "kill");
    // Windows has no signals: a killed process reports exit code 1 instead.
    if (process.platform === "win32") expect(first.status).toBe(1);
    else expect(first.signal).toBe("SIGKILL");
    expect(first.stdout).toBe(
      ["Workflow started", "Step 1: completed", "Step 2: completed"].join("\n"),
    );

    // Interrupted state is never reported as success.
    const c = new Crukx({ dbPath: join(dir, "state.db") });
    const report = await c.getRun("research-agent", "research-001");
    expect(report?.run.status).toBe("running");
    expect(report?.steps.find((s) => s.name === "3")?.status).toBe("running");
    c.close();

    const second = run(dir, "ok");
    expect(second.status).toBe(0);
    expect(second.stdout).toContain(
      "Step 1: reused\nStep 2: reused\nStep 3: completed\nWorkflow completed",
    );
    expect(counts(dir)).toEqual(["1", "2", "3", "3"]);
  });
});
