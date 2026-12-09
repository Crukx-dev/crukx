// Crash-recovery fixture. Runs as a real child process against the built SDK.
// argv: <dbPath | postgres url> <countsFile> <mode>   mode: "throw" | "kill" | "ok"
import { appendFileSync } from "node:fs";
import { Crukx, PostgresStore } from "../../dist/index.js";

const [dbPath, countsFile, mode] = process.argv.slice(2);
const pool = /^postgres(ql)?:/.test(dbPath)
  ? new (await import("pg")).default.Pool({ connectionString: dbPath })
  : undefined;
const crukx = new Crukx({
  ...(pool ? { store: new PostgresStore(pool) } : { dbPath }),
  onEvent: (e) => {
    if (e.type === "run.started") console.log("Workflow started");
    if (e.type === "step.executed") console.log(`Step ${e.step}: completed`);
    if (e.type === "step.reused") console.log(`Step ${e.step}: reused`);
    if (e.type === "step.failed") console.log(`Step ${e.step}: failed`);
    if (e.type === "run.completed") console.log("Workflow completed");
  },
});

// Each real execution appends to countsFile, so the test can prove what ran.
const work = (name, value) => async () => {
  appendFileSync(countsFile, `${name}\n`);
  return value;
};

await crukx.workflow(
  "research-agent",
  { runId: "research-001" },
  async (ctx) => {
    const a = await ctx.step(
      "1",
      { input: { topic: "World models" } },
      work("1", { notes: "a" }),
    );
    const b = await ctx.step("2", { input: a }, work("2", { draft: "b" }));
    return ctx.step("3", { input: b }, async () => {
      appendFileSync(countsFile, "3\n");
      if (mode === "throw") throw new Error("summarizer unavailable");
      if (mode === "kill") process.kill(process.pid, "SIGKILL");
      return { summary: "done" };
    });
  },
);
await pool?.end();
