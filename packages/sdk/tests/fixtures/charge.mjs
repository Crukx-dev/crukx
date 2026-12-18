// Idempotency-key fixture. Runs as a real child process against the built SDK.
// argv: <dbPath | postgres url> <dir> <runId> <mode> <externalDedup>
//   mode: "kill" (SIGKILL after the provider call, before Crukx records it) | "ok"
// The "provider" is a file-backed fake payment API that deduplicates by idempotency key, like
// Stripe: calls.log records every call it receives, charges.log every charge it actually makes.
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { Crukx, PostgresStore } from "../../dist/index.js";

const [db, dir, runId, mode, externalDedup] = process.argv.slice(2);
const pool = /^postgres(ql)?:/.test(db)
  ? new (await import("pg")).default.Pool({ connectionString: db })
  : undefined;
const crukx = new Crukx({
  ...(pool ? { store: new PostgresStore(pool) } : { dbPath: db }),
  onEvent: (e) => {
    if (e.type === "step.executed") console.log(`executed ${e.step}`);
    if (e.type === "step.reused")
      console.log(`reused ${e.step} from ${e.fromRunId}`);
  },
});

function charge(amount, key) {
  const charges = join(dir, "charges.log");
  appendFileSync(join(dir, "calls.log"), `${key}\n`);
  const done = existsSync(charges)
    ? readFileSync(charges, "utf8").split("\n")
    : [];
  if (!done.includes(key)) appendFileSync(charges, `${key}\n`);
  return { id: `ch_${key.slice(0, 8)}`, amount };
}

try {
  const out = await crukx.workflow("checkout", { runId }, (ctx) =>
    ctx.step(
      "charge",
      {
        input: { orderId: "order-1", amount: 4200 },
        idempotencyKey: "charge:order-1",
        externalDedup: externalDedup === "true",
      },
      async (s) => {
        const c = charge(4200, s.idempotencyKey);
        if (mode === "kill") process.kill(process.pid, "SIGKILL");
        return c;
      },
    ),
  );
  console.log(`result ${out.id}`);
} catch (e) {
  console.log(`error ${e.code}`);
  process.exitCode = 2;
} finally {
  await pool?.end();
}
