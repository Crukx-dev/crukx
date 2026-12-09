// Many of these run at once as real processes, all trying to execute the same run.
// argv: <dbPath | postgres url> <countsFile> <startAt ms>
import { appendFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { Crukx, PostgresStore } from "../../dist/index.js";

const [db, countsFile, startAt] = process.argv.slice(2);
const pool = /^postgres(ql)?:/.test(db)
  ? new (await import("pg")).default.Pool({ connectionString: db, max: 2 })
  : undefined;
// Start together, so opening and migrating a fresh database is part of the race.
await sleep(Math.max(0, Number(startAt) - Date.now()));

const crukx = new Crukx(
  pool ? { store: new PostgresStore(pool) } : { dbPath: db },
);
const work = (name) => async () => {
  appendFileSync(countsFile, `${name}\n`);
  await sleep(20);
  return name;
};

for (;;) {
  try {
    const out = await crukx.workflow(
      "contended",
      { runId: "r" },
      async (ctx) => {
        const a = await ctx.step("a", {}, work("a"));
        const b = await ctx.step("b", { input: a }, work("b"));
        return a + b;
      },
    );
    console.log(out);
    break;
  } catch (e) {
    if (e.code !== "RUN_IN_PROGRESS") throw e;
    await sleep(15);
  }
}
crukx.close();
await pool?.end();
