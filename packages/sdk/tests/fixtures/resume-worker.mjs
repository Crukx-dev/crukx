// Concurrent resume: many of these start at the same moment and resume one failed run.
// argv: <dbPath | postgres url> <countsFile> <startAt ms> <mode: "fail" | "resume">
// "fail" runs the workflow until step c throws; "resume" retries on RUN_IN_PROGRESS until done.
import { appendFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { Crukx, PostgresStore } from "../../dist/index.js";

const [db, countsFile, startAt, mode] = process.argv.slice(2);
const pool = /^postgres(ql)?:/.test(db)
  ? new (await import("pg")).default.Pool({ connectionString: db, max: 2 })
  : undefined;
await sleep(Math.max(0, Number(startAt) - Date.now()));
const crukx = new Crukx(
  pool ? { store: new PostgresStore(pool) } : { dbPath: db },
);
const work = (name) => async () => {
  appendFileSync(countsFile, `${name}\n`);
  if (name === "c" && mode === "fail") throw new Error("c failed");
  await sleep(30);
  return name;
};
try {
  for (;;) {
    try {
      const out = await crukx.workflow(
        "resumed",
        { runId: "r" },
        async (ctx) => {
          const a = await ctx.step("a", {}, work("a"));
          const b = await ctx.step("b", { input: a }, work("b"));
          const c = await ctx.step("c", { input: b }, work("c"));
          return ctx.step(
            "d",
            { input: c },
            async () => a + b + c + (await work("d")()),
          );
        },
      );
      console.log(out);
      break;
    } catch (e) {
      if (mode === "fail") {
        console.log(e.message);
        break;
      }
      if (e.code !== "RUN_IN_PROGRESS") throw e;
      await sleep(10 + Math.random() * 20);
    }
  }
} finally {
  await pool?.end();
  crukx.close();
}
