#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const SKILL = join(
  dirname(fileURLToPath(import.meta.url)),
  "..",
  "skill",
  "SKILL.md",
);
const HELP = `crukx — durable AI workflows

Usage:
  crukx init [--no-install]          set up @crukxdev/sdk in the current project
  crukx runs [--workflow w] [--status s] [--limit 20] [--json]
                                     list recent runs, newest first
  crukx steps <runId> [--workflow w] [--version v] [--json]
                                     a run's steps: status, time, output size, tokens
  crukx resume <runId> [--workflow w] [--version v] [-- <command>]
                                     what a rerun reuses, repeats or refuses; then
                                     runs <command> with CRUKX_RUN_ID set
  crukx dashboard [--port 4545]     read-only local dashboard at http://localhost:4545
                                     (no account or API key; nothing leaves this machine)
  crukx inspect <workflow> <runId> [--version v]
                                     a run's steps (stable output for scripts)
  crukx serve [--port 8787] [--host 127.0.0.1]
                                     HTTP gateway for other languages (docs/gateway.md);
                                     token from $CRUKX_GATEWAY_TOKEN

  Every command but init takes --tenant t (or $CRUKX_TENANT) and --db path (or $CRUKX_DB;
  default ./.crukx/state.db). runs, steps, resume, dashboard and inspect only
  read the file.
  crukx help`;

async function main(argv: string[], cwd = process.cwd()): Promise<number> {
  const [cmd, ...rest] = argv;
  if (cmd === "init") return init(cwd, !rest.includes("--no-install"));
  if (cmd === "inspect") return inspect(rest, cwd);
  if (cmd === "serve") return serve(rest, cwd);
  if (
    cmd === "runs" ||
    cmd === "steps" ||
    cmd === "resume" ||
    cmd === "dashboard"
  ) {
    const views = await import("./runs.js");
    try {
      if (cmd === "dashboard")
        return await (await import("./dashboard.js")).dashboard(rest, cwd);
      return await views[cmd](rest, cwd);
    } catch (e) {
      if (!(e instanceof views.UsageError)) throw e;
      console.error(e.message);
      return 1;
    }
  }
  console.log(HELP);
  return cmd === undefined || cmd === "help" || cmd === "--help" ? 0 : 1;
}

function init(cwd: string, install: boolean): number {
  const pkgPath = join(cwd, "package.json");
  if (!existsSync(pkgPath)) {
    console.error(
      "No package.json here. Run `npm init -y` first, or cd into your project.",
    );
    return 1;
  }
  const [major = 0, minor = 0] = process.versions.node.split(".").map(Number);
  if (major < 22 || (major === 22 && minor < 13)) {
    console.warn(
      `! Node ${process.versions.node}: @crukxdev/sdk needs Node >= 22.13 (node:sqlite).`,
    );
  }

  if (install) {
    const pm = existsSync(join(cwd, "pnpm-lock.yaml"))
      ? "pnpm"
      : existsSync(join(cwd, "yarn.lock"))
        ? "yarn"
        : existsSync(join(cwd, "bun.lockb")) ||
            existsSync(join(cwd, "bun.lock"))
          ? "bun"
          : "npm";
    const args =
      pm === "npm" ? ["install", "@crukxdev/sdk"] : ["add", "@crukxdev/sdk"];
    console.log(`→ ${pm} ${args.join(" ")}`);
    try {
      // Windows ships package managers as .cmd shims, which need a shell.
      execFileSync(pm, args, {
        cwd,
        stdio: "inherit",
        shell: process.platform === "win32",
      });
    } catch (e) {
      console.error(
        `✗ ${pm} ${args.join(" ")} failed: ${(e as Error).message}\n  Install @crukxdev/sdk manually, then run \`crukx init --no-install\`.`,
      );
      return 1;
    }
  }

  // Step results are stored in plain text: keep them out of git, and out of Docker images
  // when the project builds one.
  for (const [file, always] of [
    [".gitignore", true],
    [".dockerignore", false],
  ] as const) {
    const ignore = join(cwd, file);
    if (!always && !existsSync(ignore)) continue;
    const lines = existsSync(ignore) ? readFileSync(ignore, "utf8") : "";
    if (!lines.split(/\r?\n/).includes(".crukx/")) {
      writeFileSync(
        ignore,
        `${lines}${lines && !lines.endsWith("\n") ? "\n" : ""}.crukx/\n`,
      );
      console.log(`✓ added .crukx/ to ${file} (local workflow state)`);
    }
  }

  for (const dir of [".claude/skills/crukx", ".agents/skills/crukx"]) {
    const target = join(cwd, dir, "SKILL.md");
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, readFileSync(SKILL));
    console.log(`✓ wrote ${dir}/SKILL.md (agent skill)`);
  }

  console.log(`
Next:
  import { Crukx } from "@crukxdev/sdk";
  const crukx = new Crukx();
  await crukx.workflow("my-workflow", { runId: "run-1" }, async (ctx) => {
    const a = await ctx.step("first", { input: { prompt } }, async () => callModel(prompt));
    return ctx.step("second", { input: { a } }, async () => callModel(a));
  });

Docs: https://github.com/Crukx-dev/crukx#readme`);
  return 0;
}

async function inspect(args: string[], cwd: string): Promise<number> {
  const flag = (name: string) => {
    const i = args.indexOf(name);
    return i === -1 ? undefined : args.splice(i, 2)[1];
  };
  const version = flag("--version") ?? "0";
  const tenant = flag("--tenant") ?? process.env.CRUKX_TENANT ?? "default";
  const dbPath =
    flag("--db") ?? process.env.CRUKX_DB ?? join(cwd, ".crukx", "state.db");
  const [workflow, runId] = args;
  if (!workflow || !runId) {
    console.error(
      "usage: crukx inspect <workflow> <runId> [--version v] [--tenant t] [--db path]",
    );
    return 1;
  }
  if (dbPath !== ":memory:" && !existsSync(dbPath)) {
    console.error(`No state at ${dbPath}`);
    return 1;
  }
  const { Crukx, SqliteStore } = await import("@crukxdev/sdk");
  let crukx: InstanceType<typeof Crukx>;
  try {
    // Read-only: inspecting never creates tables, migrates or locks the file.
    crukx = new Crukx({
      store: new SqliteStore(dbPath, { readOnly: true }),
      tenant,
    });
  } catch (e) {
    console.error(`Cannot read ${dbPath}: ${(e as Error).message}`);
    return 1;
  }
  try {
    const report = await crukx.getRun(workflow, runId, version);
    if (!report) {
      console.error(
        `No run ${workflow}/${runId} (version ${version}, tenant ${tenant})`,
      );
      return 1;
    }
    const { run, steps } = report;
    console.log(
      `${run.workflow} / ${run.runId}  v${run.version}  ${run.status}${run.error ? `  (${run.error})` : ""}`,
    );
    for (const s of steps) {
      const ms = s.durationMs === null ? "" : `${s.durationMs}ms`;
      const tokens =
        s.usage && (s.usage.inputTokens || s.usage.outputTokens)
          ? ` ${s.usage.inputTokens ?? 0}+${s.usage.outputTokens ?? 0} tok`
          : "";
      const cost = s.usage?.costUsd === undefined ? "" : ` $${s.usage.costUsd}`;
      console.log(
        `  ${s.status.padEnd(9)} ${s.name}  attempts=${s.attempts} ${ms}${tokens}${cost}${s.error ? `  ${s.error}` : ""}`,
      );
    }
    return 0;
  } finally {
    crukx.close();
  }
}

async function serve(args: string[], cwd: string): Promise<number> {
  const flag = (name: string) => {
    const i = args.indexOf(name);
    return i === -1 ? undefined : args.splice(i, 2)[1];
  };
  const port = Number(flag("--port") ?? process.env.PORT ?? 8787);
  const host = flag("--host") ?? "127.0.0.1";
  const tenant = flag("--tenant") ?? process.env.CRUKX_TENANT;
  const dbPath =
    flag("--db") ?? process.env.CRUKX_DB ?? join(cwd, ".crukx", "state.db");
  const token = process.env.CRUKX_GATEWAY_TOKEN || undefined;
  if (args.length > 0 || !Number.isInteger(port) || port < 0 || port > 65535) {
    console.error(
      "usage: crukx serve [--port 8787] [--host 127.0.0.1] [--tenant t] [--db path]",
    );
    return 1;
  }
  const loopback = ["127.0.0.1", "::1", "localhost"].includes(host);
  if (!loopback && !token) {
    console.error(
      `Refusing to serve on ${host} without a token: set CRUKX_GATEWAY_TOKEN.`,
    );
    return 1;
  }
  if (dbPath !== ":memory:")
    mkdirSync(dirname(dbPath), { recursive: true, mode: 0o700 });
  const { createGateway } = await import("@crukxdev/sdk/gateway");
  const gateway = createGateway({ dbPath, tenant, token });
  const addr = await gateway.listen(port, host);
  console.log(
    `crukx gateway on http://${host.includes(":") ? `[${host}]` : host}:${addr.port} (${dbPath})`,
  );
  await new Promise<void>((resolve) => {
    for (const signal of ["SIGINT", "SIGTERM"] as const)
      process.once(signal, () => resolve());
  });
  // Open sessions are abandoned as a crash would: their in-flight effects are not repeated.
  await gateway.close();
  return 0;
}

// Bin entry: always runs (invoked via node_modules/.bin symlinks, so no main-module check).
process.exitCode = await main(process.argv.slice(2));
