// Chaos fixture: one execution of a three-step workflow that SIGKILLs itself at a chosen point.
// argv: <dbPath | postgres url> <dir> <killAt> <externalDedup: "true" | "false">
//   killAt: a:start | a:end | charge:before | charge:after | b:end | finish | none
// "a:start" / "a:end": inside step a, before / after its work: started, never committed.
// The payment provider is a file-backed fake that deduplicates by idempotency key, like Stripe:
// effects.log gets one line per charge it really makes. executions.log gets one line per step
// execution. Exit: 0 printed result, 3 SIDE_EFFECT_UNCERTAIN, killed by SIGKILL otherwise.
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { Crukx, PostgresStore } from "../../dist/index.js";

const [db, dir, killAt, externalDedup] = process.argv.slice(2);
const pool = /^postgres(ql)?:/.test(db)
  ? new (await import("pg")).default.Pool({ connectionString: db, max: 2 })
  : undefined;
const crukx = new Crukx(
  pool ? { store: new PostgresStore(pool) } : { dbPath: db },
);

const die = async (point) => {
  if (point !== killAt) return;
  process.kill(process.pid, "SIGKILL");
  await new Promise(() => {}); // never resumes
};
const ran = (step) => appendFileSync(join(dir, "executions.log"), `${step}\n`);

function provider(key) {
  const effects = join(dir, "effects.log");
  const done = existsSync(effects)
    ? readFileSync(effects, "utf8").split("\n")
    : [];
  if (!done.includes(key)) appendFileSync(effects, `${key}\n`);
  return `ch_${key.slice(0, 6)}`;
}

try {
  const out = await crukx.workflow("chaos", { runId: "r" }, async (ctx) => {
    const a = await ctx.step("a", { input: 1 }, async () => {
      ran("a");
      await die("a:start");
      const v = "A";
      await die("a:end");
      return v;
    });
    const charge = await ctx.step(
      "charge",
      {
        input: a,
        sideEffect: "reuse-result",
        externalDedup: externalDedup === "true",
      },
      async (s) => {
        ran("charge");
        await die("charge:before");
        const id = provider(s.idempotencyKey);
        await die("charge:after");
        return id;
      },
    );
    const b = await ctx.step("b", { input: charge }, async () => {
      ran("b");
      const v = `${a}+${charge}+B`;
      await die("b:end");
      return v;
    });
    await die("finish");
    return b;
  });
  console.log(out);
  process.exitCode = 0;
} catch (e) {
  console.log(e.code ?? e.message);
  process.exitCode = e.code === "SIDE_EFFECT_UNCERTAIN" ? 3 : 1;
} finally {
  await pool?.end();
  crukx.close();
}
