import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { request } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { Crukx, FatalStepError } from "@crukxdev/sdk";
import { describe, expect, it } from "vitest";

const require = createRequire(import.meta.url);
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
    expect(existsSync(join(dir, ".dockerignore"))).toBe(false);
    for (const d of [".claude", ".agents"]) {
      expect(
        readFileSync(join(dir, d, "skills/crukx/SKILL.md"), "utf8"),
      ).toMatch(/^---\nname: crukx/);
    }
  });
});

it("init keeps state out of an existing .dockerignore", () => {
  const dir = project();
  writeFileSync(join(dir, ".dockerignore"), "node_modules");
  expect(crukx(dir, "init", "--no-install").code).toBe(0);
  expect(crukx(dir, "init", "--no-install").code).toBe(0);
  expect(readFileSync(join(dir, ".dockerignore"), "utf8")).toBe(
    "node_modules\n.crukx/\n",
  );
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

  it("--tenant selects the tenant; inspect never writes to the file", async () => {
    const dir = project();
    const dbPath = join(dir, ".crukx", "state.db");
    const c = new Crukx({ dbPath, tenant: "acme" });
    await c.workflow("wf", { runId: "r1" }, (ctx) =>
      ctx.step("a", {}, async () => 1),
    );
    c.close();
    const before = readFileSync(dbPath);
    expect(crukx(dir, "inspect", "wf", "r1").err).toContain("tenant default");
    const r = crukx(dir, "inspect", "wf", "r1", "--tenant", "acme");
    expect(r.code).toBe(0);
    expect(r.out).toContain("completed a");
    expect(readFileSync(dbPath).equals(before)).toBe(true);
  });

  it("refuses a file that is not Crukx state, without touching it", () => {
    const dir = project();
    const other = join(dir, "app.txt");
    writeFileSync(other, "not a database");
    const r = crukx(dir, "inspect", "wf", "r1", "--db", other);
    expect(r.code).toBe(1);
    expect(r.err).toContain(`Cannot read ${other}`);
    expect(r.err).not.toContain("    at ");
    expect(readFileSync(other, "utf8")).toBe("not a database");
  });

  it("init reports a failed install cleanly", () => {
    const dir = project();
    writeFileSync(join(dir, "pnpm-lock.yaml"), "");
    const r = spawnSync(process.execPath, [bin, "init"], {
      cwd: dir,
      encoding: "utf8",
      env: { PATH: "/nonexistent" },
    });
    expect(r.status).toBe(1);
    expect(r.stderr).toContain("pnpm add @crukxdev/sdk failed");
    expect(r.stderr).not.toContain("    at ");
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

describe("crukx serve", () => {
  it("refuses a public address without a token, and bad flags", () => {
    const dir = project();
    const open = crukx(dir, "serve", "--host", "0.0.0.0");
    expect(open.code).toBe(1);
    expect(open.err).toContain("CRUKX_GATEWAY_TOKEN");
    expect(crukx(dir, "serve", "--port", "nope").code).toBe(1);
    expect(crukx(dir, "serve", "extra").code).toBe(1);
  });

  it("serves a run, and on SIGTERM releases it as a crash would", async () => {
    const dir = project();
    const child = spawn(process.execPath, [bin, "serve", "--port", "0"], {
      cwd: dir,
    });
    const [line] = (await once(child.stdout, "data")) as [Buffer];
    const base = /http:\S+/.exec(line.toString())?.[0];
    const post = async (path: string, body: unknown) =>
      (await fetch(`${base}${path}`, {
        method: "POST",
        body: JSON.stringify(body),
      }).then((r) => r.json())) as Record<string, unknown>;
    const s = await post("/v1/sessions", { workflow: "wf", runId: "r1" });
    const id = s.sessionId as string;
    expect(await post(`/v1/sessions/${id}/steps`, { name: "a" })).toMatchObject(
      {
        status: "execute",
      },
    );
    await post(`/v1/sessions/${id}/steps/complete`, { name: "a", value: 7 });
    await post(`/v1/sessions/${id}/steps`, {
      name: "send",
      sideEffect: "reuse-result",
    });
    child.kill("SIGTERM");
    expect((await once(child, "exit"))[0]).toBe(0);

    const c = new Crukx({ dbPath: join(dir, ".crukx", "state.db") });
    const err = await c
      .workflow("wf", { runId: "r1" }, async (ctx) => {
        expect(await ctx.step("a", {}, () => 0)).toBe(7);
        return ctx.step("send", { sideEffect: "reuse-result" }, () => 1);
      })
      .catch((e) => e);
    expect(err.code).toBe("SIDE_EFFECT_UNCERTAIN");
    c.close();
  });
});

/** A project with: report/doc-1 completed, report/doc-2 failed fatally, billing/doc-2 v3 with an interrupted charge. */
async function history() {
  const dir = project();
  const dbPath = join(dir, ".crukx", "state.db");
  const c = new Crukx({ dbPath });
  await c.workflow("report", { runId: "doc-1" }, async (ctx) => {
    await ctx.step("research", { input: 1 }, () => "x".repeat(3000));
    return ctx.step("write", { input: 2 }, () => "done");
  });
  await new Promise((r) => setTimeout(r, 5));
  await c
    .workflow("report", { runId: "doc-2" }, async (ctx) => {
      await ctx.step("research", { input: 1 }, () => "short");
      await ctx.step("write", {}, () => {
        throw new FatalStepError("write", "not a PDF");
      });
    })
    .catch(() => {});
  await new Promise((r) => setTimeout(r, 5));
  await c
    .workflow("billing", { runId: "doc-2", version: "3" }, async (ctx) => {
      await ctx.step("plain", {}, () => {
        throw new Error("flaky");
      });
    })
    .catch(() => {});
  await c
    .workflow("billing", { runId: "doc-2", version: "3" }, async (ctx) => {
      await ctx.step("plain", {}, () => 1);
      await ctx.step(
        "charge",
        { sideEffect: "reuse-result", timeoutMs: 10 },
        () => new Promise((r) => setTimeout(r, 100)),
      );
    })
    .catch(() => {});
  c.close();
  return { dir, dbPath };
}

describe("crukx runs / steps / resume", () => {
  it("runs lists newest first, filters, and prints JSON, without writing", async () => {
    const { dir, dbPath } = await history();
    const before = readFileSync(dbPath);
    const r = crukx(dir, "runs");
    expect(r.code).toBe(0);
    const lines = r.out.trim().split("\n");
    expect(lines[0]).toMatch(/^STATUS\s+WORKFLOW\s+RUN\s+VERSION\s+STEPS/);
    expect(lines.slice(1).map((l) => l.split(/\s+/).slice(0, 4))).toEqual([
      ["failed", "billing", "doc-2", "3"],
      ["failed", "report", "doc-2", "0"],
      ["completed", "report", "doc-1", "0"],
    ]);
    expect(lines[2]).toContain("1/2 (1 failed)");
    expect(lines[2]).toContain('step "write" failed fatally: not a PDF');

    const failed = crukx(
      dir,
      "runs",
      "--status",
      "failed",
      "--workflow",
      "report",
    );
    expect(failed.out.trim().split("\n").length).toBe(2);
    const json = JSON.parse(crukx(dir, "runs", "--limit", "1", "--json").out);
    expect(json).toMatchObject([
      {
        workflow: "billing",
        runId: "doc-2",
        steps: { total: 2, completed: 1, running: 1 },
      },
    ]);
    expect(readFileSync(dbPath).equals(before)).toBe(true);

    expect(crukx(dir, "runs", "--status", "weird").err).toContain(
      "--status must be",
    );
    expect(crukx(dir, "runs", "--limit", "0").code).toBe(1);
    expect(crukx(dir, "runs", "--limit").err).toContain(
      "--limit needs a value",
    );
    expect(crukx(dir, "runs", "extra").err).toContain("usage: crukx runs");
    expect(crukx(dir, "runs", "--tenant", "nobody").out).toContain(
      "No runs (tenant nobody",
    );
    expect(crukx(project(), "runs").err).toContain("No state at");
  });

  it("steps shows time, output size and marks the slowest and largest", async () => {
    const { dir } = await history();
    const r = crukx(dir, "steps", "doc-1");
    expect(r.code).toBe(0);
    expect(r.out).toContain("report / doc-1  v0  completed");
    expect(r.out).toMatch(/completed\s+research\s+1\s+\d+ms.*2\.9 KB \*/);
    expect(r.out).toMatch(/completed\s+write\s+1\s+\d+ms.*\s16 B/);
    expect(r.out).toContain("* slowest step / largest output");

    const fatal = crukx(dir, "steps", "report", "doc-2");
    expect(fatal.out).toMatch(/fatal\s+write\s+1/);

    const ambiguous = crukx(dir, "steps", "doc-2");
    expect(ambiguous.code).toBe(1);
    expect(ambiguous.err).toContain("add --workflow or --version");
    expect(ambiguous.err).toContain("billing doc-2  --version 3");

    const json = JSON.parse(
      crukx(dir, "steps", "doc-2", "--version", "3", "--json").out,
    );
    expect(json.run).toMatchObject({ workflow: "billing", version: "3" });
    expect(
      json.steps.map((s: { name: string; attempts: number }) => [
        s.name,
        s.attempts,
      ]),
    ).toEqual([
      ["plain", 2],
      ["charge", 1],
    ]);
    expect(json.steps[0]).not.toHaveProperty("output");
    expect(crukx(dir, "steps", "nope").err).toContain("No run nope");
    expect(crukx(dir, "steps").err).toContain("usage: crukx steps");
  });

  it("resume explains what a rerun reuses, repeats and refuses", async () => {
    const { dir } = await history();
    const fatal = crukx(dir, "resume", "report", "doc-2");
    expect(fatal.code).toBe(0);
    expect(fatal.out).toMatch(/reuse\s+research\s+saved result/);
    expect(fatal.out).toMatch(/refused\s+write\s+failed fatally/);
    const charge = crukx(dir, "resume", "doc-2", "--workflow", "billing");
    expect(charge.out).toMatch(/reuse\s+plain/);
    expect(charge.out).toMatch(/uncertain\s+charge\s+interrupted side effect/);
    expect(charge.out).toContain(
      'run your program again with runId "doc-2" and version "3"',
    );
    expect(charge.out).toContain(
      "crukx resume doc-2 --workflow billing --version 3 -- <command>",
    );
    expect(crukx(dir, "resume", "doc-1").out).toContain(
      "Completed: a rerun reuses every step",
    );
  });

  it("resume -- <command> runs it with the run's ids and passes its exit code", async () => {
    const { dir, dbPath } = await history();
    const script = join(dir, "rerun.mjs");
    writeFileSync(
      script,
      `import { Crukx } from ${JSON.stringify(pathToFileURL(require.resolve("@crukxdev/sdk")).href)};
const { CRUKX_RUN_ID: runId, CRUKX_WORKFLOW: wf, CRUKX_DB } = process.env;
console.log("env", wf, runId, CRUKX_DB);
const c = new Crukx();
let calls = 0;
await c.workflow(wf, { runId }, async (ctx) => {
  await ctx.step("research", { input: 1 }, () => { calls++; return "x"; });
  return ctx.step("write", { version: "fixed" }, () => { calls++; return "ok"; });
});
console.log("executed", calls);
process.exit(7);
`,
    );
    const r = spawnSync(
      process.execPath,
      [bin, "resume", "report", "doc-2", "--", process.execPath, script],
      {
        cwd: join(import.meta.dirname, ".."),
        encoding: "utf8",
        env: { ...process.env, CRUKX_DB: dbPath },
      },
    );
    // Node 22 may warn that node:sqlite is experimental; nothing else may be on stderr.
    expect(r.status).toBe(7);
    expect(r.stderr).not.toMatch(/Error/);
    expect(r.stdout).toContain(`env report doc-2 ${dbPath}`);
    // research reused; the fatal step runs again because its version changed (the fix).
    expect(r.stdout).toContain("executed 1");
    expect(
      crukx(dir, "resume", "report", "doc-2", "--", "no-such-command-crukx")
        .err,
    ).toContain("Cannot run no-such-command-crukx");
  });
});

describe("crukx dashboard", () => {
  async function serveDashboard(dir: string, ...args: string[]) {
    const child = spawn(
      process.execPath,
      [bin, "dashboard", "--port", "0", ...args],
      { cwd: dir },
    );
    const [line] = (await once(child.stdout, "data")) as [Buffer];
    const base = /http:\/\/localhost:\d+/.exec(line.toString())?.[0] as string;
    return { child, base };
  }
  const local = (base: string, path: string, host?: string, method = "GET") =>
    new Promise<{
      status: number;
      body: string;
      headers: Record<string, unknown>;
    }>((resolve, reject) => {
      const u = new URL(path, base);
      const req = request(
        {
          host: "127.0.0.1",
          port: u.port,
          path: u.pathname + u.search,
          method,
          headers: { host: host ?? u.host },
        },
        (res) => {
          let body = "";
          res.on("data", (c) => {
            body += c;
          });
          res.on("end", () =>
            resolve({
              status: res.statusCode ?? 0,
              body,
              headers: res.headers,
            }),
          );
        },
      );
      req.on("error", reject);
      req.end();
    });

  it("serves the page and read-only run data, to local requests only", async () => {
    const { dir, dbPath } = await history();
    const before = readFileSync(dbPath);
    const { child, base } = await serveDashboard(dir);
    try {
      const page = await local(base, "/");
      expect(page.status).toBe(200);
      expect(page.body).toContain("<title>Crukx runs</title>");
      expect(page.headers["content-security-policy"]).toContain(
        "default-src 'none'",
      );

      const runs = JSON.parse((await local(base, "/api/runs")).body);
      expect(
        runs.runs.map(
          (r: { workflow: string; runId: string }) =>
            `${r.workflow}/${r.runId}`,
        ),
      ).toEqual(["billing/doc-2", "report/doc-2", "report/doc-1"]);
      const failed = JSON.parse(
        (await local(base, "/api/runs?status=failed&workflow=report")).body,
      );
      expect(failed.runs.length).toBe(1);

      const detail = JSON.parse(
        (await local(base, "/api/runs/billing/doc-2?version=3")).body,
      );
      expect(
        detail.steps.map((s: { name: string; plan: { action: string } }) => [
          s.name,
          s.plan.action,
        ]),
      ).toEqual([
        ["plain", "reuse"],
        ["charge", "uncertain"],
      ]);
      expect(detail.steps[0]).not.toHaveProperty("output");
      expect(detail.steps[0].preview).toBe("1");
      const doc1 = JSON.parse(
        (await local(base, "/api/runs/report/doc-1")).body,
      );
      expect(doc1.steps[0]).toMatchObject({
        name: "research",
        outputBytes: 3012,
      });
      expect(doc1.steps[0].preview.length).toBeLessThan(3100);

      // Another site resolving to 127.0.0.1 (DNS rebinding) gets nothing.
      expect((await local(base, "/api/runs", "evil.example")).status).toBe(403);
      expect((await local(base, "/api/runs", undefined, "POST")).status).toBe(
        405,
      );
      expect((await local(base, "/api/runs/nope/nope")).status).toBe(404);
      expect((await local(base, "/api/x")).status).toBe(404);
      expect((await local(base, "/x")).status).toBe(404);
    } finally {
      child.kill("SIGTERM");
      expect((await once(child, "exit"))[0]).toBe(0);
    }
    expect(readFileSync(dbPath).equals(before)).toBe(true);
  });

  it("reports a busy port and bad flags", async () => {
    const { dir } = await history();
    const { child, base } = await serveDashboard(dir);
    try {
      const port = new URL(base).port;
      const busy = crukx(dir, "dashboard", "--port", port);
      expect(busy.code).toBe(1);
      expect(busy.err).toContain(`Port ${port} is in use`);
    } finally {
      child.kill("SIGTERM");
      await once(child, "exit");
    }
    expect(crukx(dir, "dashboard", "--port", "x").err).toContain(
      "--port must be",
    );
    expect(crukx(dir, "dashboard", "extra").err).toContain(
      "usage: crukx dashboard",
    );
    expect(crukx(project(), "dashboard").err).toContain("No state at");
  });
});
