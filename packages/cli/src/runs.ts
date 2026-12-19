/**
 * Read-only views of local Crukx state: `crukx runs`, `crukx steps`, `crukx resume`.
 * They open the state file read-only, so they never create, migrate, lock or change it, and
 * need no API key: everything stays on this machine.
 */
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import type {
  Crukx as CrukxType,
  RunRecord,
  Status,
  StepReport,
} from "@crukxdev/sdk";

export interface Flags {
  /** Positional arguments, before any `--`. */
  args: string[];
  /** Everything after `--`. */
  command: string[];
  get(name: string): string | undefined;
  has(name: string): boolean;
}

/** `--name value` flags and boolean `--name` switches, up to a `--`. */
export function parseFlags(argv: string[], switches: string[] = []): Flags {
  const end = argv.indexOf("--");
  const own = end === -1 ? argv : argv.slice(0, end);
  const values = new Map<string, string>();
  const on = new Set<string>();
  const args: string[] = [];
  for (let i = 0; i < own.length; i++) {
    const a = own[i] as string;
    if (!a.startsWith("--")) args.push(a);
    else if (switches.includes(a)) on.add(a);
    else {
      const v = own[i + 1];
      if (v === undefined || v.startsWith("--"))
        throw new UsageError(`${a} needs a value`);
      values.set(a, v);
      i++;
    }
  }
  return {
    args,
    command: end === -1 ? [] : argv.slice(end + 1),
    get: (name) => values.get(name),
    has: (name) => on.has(name),
  };
}

export class UsageError extends Error {}

interface Opened {
  crukx: CrukxType;
  dbPath: string;
  tenant: string;
}

/** The local state, read-only. Undefined (after printing why) if it cannot be read. */
export async function openState(
  flags: Flags,
  cwd: string,
): Promise<Opened | undefined> {
  const tenant = flags.get("--tenant") ?? process.env.CRUKX_TENANT ?? "default";
  const dbPath =
    flags.get("--db") ??
    process.env.CRUKX_DB ??
    join(cwd, ".crukx", "state.db");
  if (dbPath !== ":memory:" && !existsSync(dbPath)) {
    console.error(`No state at ${dbPath}`);
    return undefined;
  }
  const { Crukx, SqliteStore } = await import("@crukxdev/sdk");
  try {
    const store = new SqliteStore(dbPath, { readOnly: true });
    return { crukx: new Crukx({ store, tenant }), dbPath, tenant };
  } catch (e) {
    console.error(`Cannot read ${dbPath}: ${(e as Error).message}`);
    return undefined;
  }
}

const STATUSES: Status[] = ["running", "completed", "failed"];

export async function runs(argv: string[], cwd: string): Promise<number> {
  const flags = parseFlags(argv, ["--json"]);
  if (flags.args.length > 0)
    throw new UsageError(
      "usage: crukx runs [--workflow w] [--status running|completed|failed] [--limit n] [--json]",
    );
  const status = flags.get("--status") as Status | undefined;
  if (status !== undefined && !STATUSES.includes(status))
    throw new UsageError(`--status must be one of ${STATUSES.join(", ")}`);
  const limit = Number(flags.get("--limit") ?? 20);
  if (!(Number.isInteger(limit) && limit > 0))
    throw new UsageError("--limit must be a positive integer");
  const state = await openState(flags, cwd);
  if (!state) return 1;
  try {
    const list = await state.crukx.listRuns({
      workflow: flags.get("--workflow"),
      status,
      limit,
    });
    const rows = await Promise.all(
      list.map(async (run) => ({
        run,
        steps:
          (await state.crukx.getRun(run.workflow, run.runId, run.version))
            ?.steps ?? [],
      })),
    );
    if (flags.has("--json")) {
      console.log(
        JSON.stringify(
          rows.map(({ run, steps }) => ({ ...run, steps: counts(steps) })),
          null,
          2,
        ),
      );
      return 0;
    }
    if (rows.length === 0) {
      console.log(`No runs (tenant ${state.tenant}, ${state.dbPath})`);
      return 0;
    }
    const now = Date.now();
    table(
      ["STATUS", "WORKFLOW", "RUN", "VERSION", "STEPS", "TIME", "UPDATED", ""],
      rows.map(({ run, steps }) => {
        const c = counts(steps);
        return [
          run.status,
          run.workflow,
          run.runId,
          run.version,
          `${c.completed}/${c.total}${c.failed ? ` (${c.failed} failed)` : ""}`,
          duration(c.durationMs),
          ago(now - run.updatedAt),
          run.error ? clip(run.error, 60) : "",
        ];
      }),
    );
    return 0;
  } finally {
    state.crukx.close();
  }
}

export function counts(steps: StepReport[]) {
  return {
    total: steps.length,
    completed: steps.filter((s) => s.status === "completed").length,
    failed: steps.filter((s) => s.status === "failed").length,
    running: steps.filter((s) => s.status === "running").length,
    durationMs: steps.reduce((t, s) => t + (s.durationMs ?? 0), 0),
    outputBytes: steps.reduce((t, s) => t + (s.outputBytes ?? 0), 0),
  };
}

/** `<runId>`, or `<workflow> <runId>`; --workflow and --version narrow it down. */
async function findRun(
  state: Opened,
  flags: Flags,
  usage: string,
): Promise<RunRecord | undefined> {
  const [first, second, ...extra] = flags.args;
  if (first === undefined || extra.length > 0) throw new UsageError(usage);
  const [workflow, runId] =
    second === undefined ? [flags.get("--workflow"), first] : [first, second];
  const matches = await state.crukx.listRuns({
    runId,
    workflow,
    version: flags.get("--version"),
    limit: 20,
  });
  if (matches.length === 1) return matches[0];
  if (matches.length === 0) {
    console.error(
      `No run ${workflow ? `${workflow}/` : ""}${runId} (tenant ${state.tenant}, ${state.dbPath})`,
    );
    return undefined;
  }
  console.error(
    `Run id ${runId} exists more than once; add --workflow or --version:\n${matches
      .map((r) => `  ${r.workflow} ${r.runId}  --version ${r.version}`)
      .join("\n")}`,
  );
  return undefined;
}

export async function steps(argv: string[], cwd: string): Promise<number> {
  const flags = parseFlags(argv, ["--json"]);
  const usage =
    "usage: crukx steps <runId> [--workflow w] [--version v] [--json]";
  const state = await openState(flags, cwd);
  if (!state) return 1;
  try {
    const run = await findRun(state, flags, usage);
    if (!run) return 1;
    const report = await state.crukx.getRun(
      run.workflow,
      run.runId,
      run.version,
    );
    const list = report?.steps ?? [];
    if (flags.has("--json")) {
      console.log(
        JSON.stringify(
          { run, steps: list.map(({ output: _, ...s }) => s) },
          null,
          2,
        ),
      );
      return 0;
    }
    header(run);
    if (list.length === 0) {
      console.log("  no steps recorded");
      return 0;
    }
    const slowest = Math.max(...list.map((s) => s.durationMs ?? 0));
    const biggest = Math.max(...list.map((s) => s.outputBytes ?? 0));
    table(
      ["STATUS", "STEP", "TRIES", "TIME", "OUTPUT", "TOKENS", "COST", ""],
      list.map((s) => [
        s.fatal ? "fatal" : s.status,
        s.name,
        String(s.attempts),
        mark(duration(s.durationMs), slowest > 0 && s.durationMs === slowest),
        mark(bytes(s.outputBytes), biggest > 0 && s.outputBytes === biggest),
        s.usage && (s.usage.inputTokens || s.usage.outputTokens)
          ? `${s.usage.inputTokens ?? 0}+${s.usage.outputTokens ?? 0}`
          : "",
        s.usage?.costUsd === undefined ? "" : `$${s.usage.costUsd}`,
        s.error ? clip(s.error, 60) : "",
      ]),
      "  ",
    );
    if (list.length > 1) console.log("\n  * slowest step / largest output");
    return 0;
  } finally {
    state.crukx.close();
  }
}

type Plan = "reuse" | "run again" | "refused" | "uncertain";

/** What rerunning this run, with the same step inputs and versions, will do with each step. */
export function plan(s: StepReport): [Plan, string] {
  if (s.status === "completed")
    return s.sideEffect === "execute-again"
      ? ["run again", 'sideEffect "execute-again"']
      : [
          "reuse",
          `saved result${s.durationMs === null ? "" : `, ${duration(s.durationMs)} not repeated`}`,
        ];
  if (s.status === "failed")
    return s.fatal
      ? [
          "refused",
          "failed fatally; reruns throw FatalStepError until its input or version changes",
        ]
      : ["run again", `failed: ${clip(s.error ?? "", 60)}`];
  return s.sideEffect === "reuse-result"
    ? [
        "uncertain",
        "interrupted side effect: throws SideEffectUncertainError (or runs again with externalDedup); check whether it happened",
      ]
    : ["run again", "interrupted"];
}

export async function resume(argv: string[], cwd: string): Promise<number> {
  const flags = parseFlags(argv);
  const usage =
    "usage: crukx resume <runId> [--workflow w] [--version v] [-- <command to rerun>]";
  const state = await openState(flags, cwd);
  if (!state) return 1;
  let run: RunRecord | undefined;
  let list: StepReport[];
  try {
    run = await findRun(state, flags, usage);
    if (!run) return 1;
    list =
      (await state.crukx.getRun(run.workflow, run.runId, run.version))?.steps ??
      [];
  } finally {
    state.crukx.close();
  }
  header(run);
  if (run.status === "completed")
    console.log("  Completed: a rerun reuses every step and executes nothing.");
  const leaseLeft = (run.leaseExpires ?? 0) - Date.now();
  if (run.status === "running" && leaseLeft > 0)
    console.log(
      `  Held by ${run.leaseOwner} for ${duration(leaseLeft)} more (sooner if that process died on this machine). Until then a rerun throws RunInProgressError.`,
    );
  else if (run.status === "running")
    console.log("  Interrupted: its process stopped. It can be resumed now.");
  if (list.length > 0) {
    console.log(
      "\n  Rerunning it with the same step inputs and versions will:",
    );
    table(
      ["", "STEP", ""],
      list.map((s) => {
        const [what, why] = plan(s);
        return [what, s.name, why];
      }),
      "    ",
    );
  }
  console.log(
    "\n  Steps not recorded yet execute as new. A step whose input or version changed executes again.",
  );
  if (flags.command.length === 0) {
    console.log(
      `\n  To resume, run your program again with runId "${run.runId}"${run.version === "0" ? "" : ` and version "${run.version}"`},\n  or: crukx resume ${run.runId} --workflow ${run.workflow}${run.version === "0" ? "" : ` --version ${run.version}`} -- <command>  (it gets CRUKX_RUN_ID, CRUKX_WORKFLOW, CRUKX_VERSION).`,
    );
    return 0;
  }
  const [cmd, ...args] = flags.command as [string, ...string[]];
  console.log(`\n→ ${flags.command.join(" ")}`);
  const child = spawn(cmd, args, {
    cwd,
    stdio: "inherit",
    env: {
      ...process.env,
      CRUKX_RUN_ID: run.runId,
      CRUKX_WORKFLOW: run.workflow,
      CRUKX_VERSION: run.version,
      CRUKX_TENANT: state.tenant,
      CRUKX_DB: state.dbPath,
    },
  });
  return new Promise((resolve) => {
    child.once("error", (e) => {
      console.error(`Cannot run ${cmd}: ${e.message}`);
      resolve(1);
    });
    child.once("exit", (code, signal) => resolve(code ?? (signal ? 1 : 0)));
  });
}

function header(run: RunRecord) {
  console.log(
    `${run.workflow} / ${run.runId}  v${run.version}  ${run.status}${run.error ? `  (${run.error})` : ""}`,
  );
}

function table(head: string[], rows: string[][], indent = "") {
  const all = [head, ...rows];
  const widths = head.map((_, i) =>
    Math.max(...all.map((r) => (r[i] ?? "").length)),
  );
  for (const r of all)
    console.log(
      indent +
        r
          .map((cell, i) =>
            i === r.length - 1 ? cell : cell.padEnd(widths[i] ?? 0),
          )
          .join("  ")
          .trimEnd(),
    );
}

function mark(text: string, on: boolean) {
  return on ? `${text} *` : text;
}

export function duration(ms: number | null): string {
  if (ms === null) return "";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  const m = Math.floor(ms / 60_000);
  if (m < 60) return `${m}m${Math.round((ms % 60_000) / 1000)}s`;
  return `${Math.floor(m / 60)}h${m % 60}m`;
}

export function bytes(n: number | null): string {
  if (n === null) return "";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}

function ago(ms: number): string {
  if (ms < 60_000) return "just now";
  return `${duration(Math.floor(ms / 60_000) * 60_000).replace(/0s$/, "")} ago`;
}

function clip(s: string, n: number) {
  const line = s.split("\n")[0] ?? "";
  return line.length > n ? `${line.slice(0, n - 1)}…` : line;
}
