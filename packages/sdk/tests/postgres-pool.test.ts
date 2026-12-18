import { describe, expect, it, vi } from "vitest";
import { InvalidArgumentError, PostgresStore } from "../src/index.js";
import { postgresStore } from "../src/pg.js";

const url = process.env.CRUKX_TEST_POSTGRES;

describe("postgresStore (@crukxdev/sdk/pg)", () => {
  it("is not exported from the main entry, so bundlers never look for pg", async () => {
    const main = await import("../src/index.js");
    expect("postgresStore" in main).toBe(false);
  });

  it.each([
    ["", {}],
    ["postgres://localhost/x", { max: 0 }],
    ["postgres://localhost/x", { max: 1.5 }],
  ])("rejects %j %j before creating a pool", async (cs, options) => {
    await expect(postgresStore(cs, options)).rejects.toThrow(
      InvalidArgumentError,
    );
  });

  it("creates a pool lazily: no connection until the first query", async () => {
    // Nothing listens on port 1; creating and closing the store must not fail.
    const store = await postgresStore("postgres://localhost:1/x", { max: 3 });
    expect(store).toBeInstanceOf(PostgresStore);
    store.close();
  });

  it("close() on a store wrapping your own client leaves the client alone", () => {
    const client = { query: vi.fn(), end: vi.fn() };
    new PostgresStore(client).close();
    expect(client.end).not.toHaveBeenCalled();
  });
});

describe.skipIf(!url)("postgresStore on a real server", () => {
  const cs = url as string;

  it("runs and resumes a workflow, then ends its pool", async () => {
    const store = await postgresStore(cs, { max: 2 });
    await store.migrate();
    const runId = `pool-${Date.now()}`;
    let n = 0;
    const wf = (crukx: InstanceType<typeof import("../src/index.js").Crukx>) =>
      crukx.workflow("pool", { runId }, (ctx) =>
        ctx.step("a", {}, async () => ++n),
      );
    const { Crukx } = await import("../src/index.js");
    expect(await wf(new Crukx({ store }))).toBe(1);
    expect(await wf(new Crukx({ store }))).toBe(1);
    expect(n).toBe(1);
    store.close();
    await expect(
      store.getRun({
        tenant: "default",
        workflow: "pool",
        version: "0",
        runId,
      }),
    ).rejects.toThrow();
  });

  it("closing twice does not crash the process", async () => {
    const store = await postgresStore(cs);
    await store.migrate();
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    store.close();
    store.close();
    await new Promise((r) => setTimeout(r, 100));
    expect(errors).not.toHaveBeenCalled();
    errors.mockRestore();
  });

  it("survives an idle pooled connection being killed by the server", async () => {
    const poolErrors: Error[] = [];
    const tagged = new URL(cs);
    tagged.searchParams.set("application_name", "crukx-idle-drop-test");
    const store = await postgresStore(tagged.toString(), {
      max: 1,
      onPoolError: (e) => poolErrors.push(e),
    });
    await store.migrate(); // leaves one idle connection in the pool
    // Terminate it from the server side, as a restart or an idle timeout on Neon/RDS would.
    const { default: pg } = await import("pg");
    const killer = new pg.Client({ connectionString: cs });
    await killer.connect();
    await killer.query(
      `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
       WHERE application_name = 'crukx-idle-drop-test'`,
    );
    await killer.end();
    await expect.poll(() => poolErrors.length).toBeGreaterThan(0);
    // The pool replaces the dead connection: the store keeps working.
    await store.migrate();
    store.close();
  });
});
