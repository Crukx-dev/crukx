import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Crukx } from "@crukx/sdk";
import { describe, expect, it } from "vitest";

const bin = join(import.meta.dirname, "..", "dist", "cli.js");
const crukx = (cwd: string, ...args: string[]) => {
  const r = spawnSync(process.execPath, [bin, ...args], {
    cwd,
    encoding: "utf8",
  });
  return { code: r.status, out: r.stdout, err: r.stderr };
};
const project = () => {
  const dir = mkdtempSync(join(tmpdir(), "crukx-cli-"));
  writeFileSync(join(dir, "package.json"), '{"name":"app"}');
  return dir;
};

describe("crukx init", () => {
  it("refuses without package.json", () => {
    const r = crukx(mkdtempSync(join(tmpdir(), "x-")), "init", "--no-install");
    expect(r.code).toBe(1);
    expect(r.err).toContain("No package.json");
  });

  it("ignores state and installs the agent skill, idempotently", () => {
    const dir = project();
    writeFileSync(join(dir, ".gitignore"), "node_modules");
    expect(crukx(dir, "init", "--no-install").code).toBe(0);
    expect(crukx(dir, "init", "--no-install").code).toBe(0);
    expect(readFileSync(join(dir, ".gitignore"), "utf8")).toBe(
      "node_modules\n.crukx/\n",
    );
    for (const d of [".claude", ".agents"]) {
      expect(
        readFileSync(join(dir, d, "skills/crukx/SKILL.md"), "utf8"),
      ).toMatch(/^---\nname: crukx/);
    }
  });
});

describe("crukx inspect", () => {
  it("prints the real state of a run", async () => {
    const dir = project();
    const dbPath = join(dir, ".crukx", "state.db");
    const c = new Crukx({ dbPath });
    await c
      .workflow("wf", { runId: "r1" }, async (ctx) => {
        await ctx.step("a", {}, async (s) => {
          s.reportUsage({ inputTokens: 10, outputTokens: 2, costUsd: 0.01 });
          return 1;
        });
        await ctx.step("b", {}, async () => {
          throw new Error("rate limited");
        });
      })
      .catch(() => {});
    c.close();
    const r = crukx(dir, "inspect", "wf", "r1");
    expect(r.code).toBe(0);
    expect(r.out).toContain("wf / r1  v0  failed  (Error: rate limited)");
    expect(r.out).toMatch(/completed\s+a\s+attempts=1 \d+ms 10\+2 tok \$0\.01/);
    expect(r.out).toMatch(
      /failed\s+b\s+attempts=1 \d+ms\s+Error: rate limited/,
    );
  });

  it("reports missing state and missing runs", () => {
    const dir = project();
    expect(crukx(dir, "inspect", "wf", "r1").err).toContain("No state at");
    expect(crukx(dir, "inspect").code).toBe(1);
  });

  it("help", () => {
    expect(crukx(project(), "help").out).toContain("crukx init");
    expect(crukx(project(), "bogus").code).toBe(1);
  });
});
