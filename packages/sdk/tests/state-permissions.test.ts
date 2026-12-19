import {
  chmodSync,
  closeSync,
  mkdtempSync,
  openSync,
  readdirSync,
  statSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { Crukx } from "../src/index.js";

const mode = (p: string) => statSync(p).mode & 0o777;

describe.skipIf(process.platform === "win32")("state file permissions", () => {
  it("new state is private to its owner: directory 0700, files 0600 (WAL included)", async () => {
    const dir = join(
      mkdtempSync(join(tmpdir(), "crukx-perm-")),
      "app",
      ".crukx",
    );
    const c = new Crukx({ dbPath: join(dir, "state.db") });
    await c.workflow("w", { runId: "r" }, (ctx) =>
      ctx.step("s", {}, () => "secret"),
    );
    const files = readdirSync(dir);
    expect(files).toEqual(
      expect.arrayContaining(["state.db", "state.db-wal", "state.db-shm"]),
    );
    expect(mode(dir).toString(8)).toBe("700");
    for (const f of files)
      expect([f, mode(join(dir, f)).toString(8)]).toEqual([f, "600"]);
    c.close();
  });

  it("an existing file keeps the permissions its owner chose", () => {
    const path = join(mkdtempSync(join(tmpdir(), "crukx-perm-")), "shared.db");
    closeSync(openSync(path, "w", 0o640));
    chmodSync(path, 0o640);
    new Crukx({ dbPath: path }).close();
    expect(mode(path).toString(8)).toBe("640");
  });
});
