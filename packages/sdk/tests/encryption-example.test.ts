// The "encrypt sensitive outputs in your code" example from SECURITY.md, verbatim in behaviour:
// the state holds only ciphertext, reuse and integrity checks still work, a wrong key fails.
import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { Crukx } from "../src/index.js";

let key = randomBytes(32);

function seal(value: unknown): string {
  const iv = randomBytes(12);
  const c = createCipheriv("aes-256-gcm", key, iv);
  const data = Buffer.concat([
    c.update(JSON.stringify(value), "utf8"),
    c.final(),
  ]);
  return Buffer.concat([iv, c.getAuthTag(), data]).toString("base64");
}

function unseal<T>(sealed: string): T {
  const b = Buffer.from(sealed, "base64");
  const d = createDecipheriv("aes-256-gcm", key, b.subarray(0, 12));
  d.setAuthTag(b.subarray(12, 28));
  return JSON.parse(
    Buffer.concat([d.update(b.subarray(28)), d.final()]).toString("utf8"),
  );
}

it("sealed step outputs: ciphertext at rest, reuse unaffected, wrong key refused", async () => {
  const dbPath = join(mkdtempSync(join(tmpdir(), "crukx-seal-")), "state.db");
  const confidential = "patient 4471: diagnosis confidential";
  let calls = 0;
  const run = async () => {
    const c = new Crukx({ dbPath });
    try {
      return unseal<string>(
        await c.workflow("w", { runId: "r" }, (ctx) =>
          ctx.step("summarize", { input: { docId: 1 } }, async () => {
            calls++;
            return seal(confidential);
          }),
        ),
      );
    } finally {
      c.close();
    }
  };
  expect(await run()).toBe(confidential);
  expect(await run()).toBe(confidential);
  expect(calls).toBe(1);
  expect(readFileSync(dbPath).includes(Buffer.from("patient 4471"))).toBe(
    false,
  );
  key = randomBytes(32);
  await expect(run()).rejects.toThrow(/bad decrypt|authenticate|unable/i);
});
