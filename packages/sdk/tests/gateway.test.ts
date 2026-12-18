import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { afterEach, describe, expect, it } from "vitest";
import {
  type Gateway,
  type GatewayOptions,
  createGateway,
} from "../src/gateway.js";
import { Crukx, SqliteStore } from "../src/index.js";
import { canonicalize } from "../src/json.js";

const open: Gateway[] = [];
afterEach(async () => {
  await Promise.all(open.splice(0).map((g) => g.close()));
});

const dbFile = () => join(mkdtempSync(join(tmpdir(), "crukx-gw-")), "state.db");

async function gateway(options: GatewayOptions = {}) {
  const g = createGateway({ dbPath: ":memory:", ...options });
  open.push(g);
  const { port } = await g.listen();
  return client(`http://127.0.0.1:${port}`, options.token);
}

type Json = Record<string, unknown> & {
  error?: { code: string; message: string };
};

function client(base: string, token?: string) {
  const call = async (method: string, path: string, body?: unknown) => {
    const res = await fetch(base + path, {
      method,
      headers: token ? { authorization: `Bearer ${token}` } : {},
      body:
        body === undefined
          ? undefined
          : typeof body === "string"
            ? body
            : JSON.stringify(body),
    });
    return { status: res.status, body: (await res.json()) as Json };
  };
  const post = (path: string, body: unknown = {}) => call("POST", path, body);
  return {
    base,
    call,
    post,
    start: async (body: Record<string, unknown>) => {
      const r = await post("/v1/sessions", body);
      return { ...r, id: r.body.sessionId as string };
    },
    step: (id: string, body: Record<string, unknown>) =>
      post(`/v1/sessions/${id}/steps`, body),
    complete: (id: string, name: string, value: unknown, usage?: unknown) =>
      post(`/v1/sessions/${id}/steps/complete`, { name, value, usage }),
    fail: (id: string, name: string, error: string, fatal?: boolean) =>
      post(`/v1/sessions/${id}/steps/fail`, { name, error, fatal }),
    finish: (id: string, result?: unknown) =>
      post(`/v1/sessions/${id}/complete`, { result }),
  };
}

/** A whole run through the gateway: start, two steps, complete. Returns what executed. */
async function pipeline(c: ReturnType<typeof client>, runId: string) {
  const executed: string[] = [];
  const s = await c.start({ workflow: "pipeline", runId });
  expect(s.status).toBe(201);
  let value: unknown;
  for (const [name, input] of [
    ["draft", { model: "m", temperature: 1.0 }],
    ["polish", { n: 2 }],
  ] as const) {
    const r = await c.step(s.id, { name, input });
    if (r.body.status === "execute") {
      executed.push(name);
      const done = await c.complete(
        s.id,
        name,
        { text: `${name}!` },
        { inputTokens: 3 },
      );
      expect(done.body).toEqual({
        status: "completed",
        value: { text: `${name}!` },
      });
      value = done.body.value;
    } else {
      expect(r.body.status).toBe("reused");
      value = r.body.value;
    }
  }
  const f = await c.finish(s.id, value);
  expect(f.body).toEqual({ status: "completed", result: value });
  return executed;
}

describe("HTTP gateway", () => {
  it("executes steps once, then reuses them; Node reuses gateway steps and back", async () => {
    const db = dbFile();
    const c = await gateway({ dbPath: db });
    expect(await pipeline(c, "r1")).toEqual(["draft", "polish"]);
    expect(await pipeline(c, "r1")).toEqual([]);

    // The in-process engine sees the same records: same hashes, same schema.
    const node = new Crukx({ dbPath: db });
    let calls = 0;
    const r = await node.workflow("pipeline", { runId: "r1" }, (ctx) =>
      ctx.step("draft", { input: { model: "m", temperature: 1.0 } }, () => {
        calls++;
        return null;
      }),
    );
    expect([r, calls]).toEqual([{ text: "draft!" }, 0]);
    await node.workflow("pipeline", { runId: "r2" }, async (ctx) => {
      await ctx.step(
        "draft",
        { input: { model: "m", temperature: 1 } },
        () => ({ text: "draft!" }),
      );
      return ctx.step("polish", { input: { n: 2 } }, () => ({
        text: "polish!",
      }));
    });
    node.close();
    expect(await pipeline(c, "r2")).toEqual([]);

    const report = await c.call("GET", "/v1/runs/pipeline/r1");
    expect(report.body.run).toMatchObject({ status: "completed", runId: "r1" });
    const steps = report.body.steps as { name: string; usage: unknown }[];
    expect(steps.map((s) => [s.name, s.usage])).toEqual([
      ["draft", { inputTokens: 3 }],
      ["polish", { inputTokens: 3 }],
    ]);
    expect(
      (await c.call("GET", "/v1/runs/pipeline/nope?version=0")).status,
    ).toBe(404);
  });

  it("a failed step executes again on resume; a fatal one is refused until fixed", async () => {
    const c = await gateway();
    let s = await c.start({ workflow: "w", runId: "r" });
    expect((await c.step(s.id, { name: "a" })).body).toMatchObject({
      status: "execute",
      attempt: 1,
    });
    expect((await c.fail(s.id, "a", "flaky")).body).toEqual({
      status: "failed",
      error: { code: "INTERNAL", message: "RemoteError: flaky" },
    });
    expect(
      (await c.post(`/v1/sessions/${s.id}/fail`, { error: "gave up" })).body,
    ).toEqual({
      status: "failed",
      error: { code: "INTERNAL", message: "RemoteError: gave up" },
    });

    s = await c.start({ workflow: "w", runId: "r" });
    expect((await c.step(s.id, { name: "a" })).body).toMatchObject({
      status: "execute",
      attempt: 2,
    });
    const fatal = await c.fail(s.id, "a", "bad config", true);
    expect(fatal.body.error).toEqual({
      code: "FATAL_STEP",
      message: 'step "a" failed fatally: bad config',
    });
    await c.post(`/v1/sessions/${s.id}/fail`, { error: "fatal" });

    s = await c.start({ workflow: "w", runId: "r" });
    const refused = await c.step(s.id, { name: "a" });
    expect([refused.status, refused.body.error?.code]).toEqual([
      409,
      "FATAL_STEP",
    ]);
    // A new step version is a fix: it executes.
    expect((await c.step(s.id, { name: "a2", version: "2" })).body.status).toBe(
      "execute",
    );
  });

  it("idempotency keys match the TypeScript SDK and span runs", async () => {
    const c = await gateway({ tenant: "acme" });
    const s1 = await c.start({ workflow: "checkout", runId: "o1" });
    const r = await c.step(s1.id, {
      name: "charge",
      input: { a: 1 },
      idempotencyKey: "charge:o1",
    });
    const expected = createHash("sha256")
      .update(canonicalize(["acme", "idempotencyKey", "charge:o1"]))
      .digest("hex")
      .slice(0, 32);
    expect(r.body).toEqual({
      status: "execute",
      attempt: 1,
      idempotencyKey: expected,
    });

    // While run o1 holds the key, another run may not execute the effect.
    const s2 = await c.start({ workflow: "checkout", runId: "o2" });
    const busy = await c.step(s2.id, {
      name: "charge",
      input: { a: 1 },
      idempotencyKey: "charge:o1",
    });
    expect(busy.body.error?.code).toBe("IDEMPOTENCY_KEY_IN_USE");

    await c.complete(s1.id, "charge", { id: "ch_1" });
    const s3 = await c.start({ workflow: "checkout", runId: "o3" });
    expect(
      (
        await c.step(s3.id, {
          name: "charge",
          input: { a: 1 },
          idempotencyKey: "charge:o1",
          version: null,
        })
      ).body,
    ).toEqual({ status: "reused", value: { id: "ch_1" } });
  });

  it("a step that times out is failed, whatever the client reports later", async () => {
    const c = await gateway();
    const s = await c.start({ workflow: "w", runId: "r" });
    await c.step(s.id, { name: "slow", timeoutMs: 30 });
    await new Promise((r) => setTimeout(r, 80));
    const late = await c.complete(s.id, "slow", 1);
    expect(late.body).toMatchObject({
      status: "failed",
      error: { code: "STEP_TIMEOUT" },
    });
  });

  it("runs parallel steps in one session; refuses to finish while steps execute", async () => {
    const c = await gateway();
    const s = await c.start({ workflow: "w", runId: "r" });
    const [a, b] = await Promise.all([
      c.step(s.id, { name: "a" }),
      c.step(s.id, { name: "b" }),
    ]);
    expect([a.body.status, b.body.status]).toEqual(["execute", "execute"]);
    const dup = await c.step(s.id, { name: "a" });
    expect([dup.status, dup.body.error?.code]).toEqual([409, "DUPLICATE_STEP"]);
    const early = await c.finish(s.id);
    expect([early.status, early.body.error?.code]).toEqual([
      409,
      "STEPS_IN_FLIGHT",
    ]);
    await c.complete(s.id, "b", undefined);
    expect((await c.complete(s.id, "a", "A")).body.value).toBe("A");
    expect((await c.post(`/v1/sessions/${s.id}/heartbeat`)).body).toEqual({
      ok: true,
    });
    expect((await c.finish(s.id)).body).toEqual({
      status: "completed",
      result: null,
    });
    // A finished session is gone.
    expect((await c.step(s.id, { name: "c" })).status).toBe(404);
  });

  it("an abandoned session is a crash: in-flight effects are never repeated", async () => {
    const c = await gateway({ sessionTtlMs: 100 });
    const s = await c.start({ workflow: "pay", runId: "r" });
    await c.step(s.id, { name: "plain" });
    await c.step(s.id, { name: "charge", sideEffect: "reuse-result" });
    // Locked while the session lives.
    const locked = await c.start({ workflow: "pay", runId: "r" });
    expect([locked.status, locked.body.error?.code]).toEqual([
      409,
      "RUN_IN_PROGRESS",
    ]);

    await new Promise((r) => setTimeout(r, 250)); // the client goes quiet
    expect((await c.complete(s.id, "charge", "late")).status).toBe(404);
    // Released at once; the charge may have happened, so it is not executed again.
    const next = await c.start({ workflow: "pay", runId: "r" });
    expect(next.status).toBe(201);
    expect((await c.step(next.id, { name: "plain" })).body.status).toBe(
      "execute",
    );
    const charge = await c.step(next.id, {
      name: "charge",
      sideEffect: "reuse-result",
    });
    expect([charge.status, charge.body.error?.code]).toEqual([
      409,
      "SIDE_EFFECT_UNCERTAIN",
    ]);
    const report = await c.call("GET", "/v1/runs/pay/r");
    expect(
      (report.body.steps as { name: string; status: string }[]).find(
        (x) => x.name === "charge",
      ),
    ).toMatchObject({ status: "running" });

    // Explicit abandon (a client shutting down) works the same, immediately.
    expect((await c.post(`/v1/sessions/${next.id}/abandon`)).body).toEqual({
      status: "abandoned",
    });
    expect((await c.start({ workflow: "pay", runId: "r" })).status).toBe(201);
  });

  it("survives the gateway process being killed mid-step", async () => {
    const db = dbFile();
    const run = async () => {
      const child = spawn(
        process.execPath,
        [join(import.meta.dirname, "fixtures", "gateway.mjs"), db],
        {
          stdio: ["ignore", "pipe", "inherit"],
        },
      );
      const [line] = await createInterface({ input: child.stdout })
        [Symbol.asyncIterator]()
        .next()
        .then((r) => [r.value as string]);
      return { child, c: client(`http://127.0.0.1:${line}`) };
    };
    const first = await run();
    const s = await first.c.start({ workflow: "w", runId: "r" });
    await first.c.step(s.id, { name: "done" });
    await first.c.complete(s.id, "done", 1);
    await first.c.step(s.id, { name: "email", sideEffect: "reuse-result" });
    await first.c.step(s.id, { name: "compute" });
    const exited = new Promise((r) =>
      first.child.once("exit", (_, signal) => r(signal)),
    );
    first.child.kill("SIGKILL");
    expect(await exited).toBe("SIGKILL");

    // The dead gateway's lease is taken over at once (its process is gone).
    const second = await run();
    try {
      const t = await second.c.start({ workflow: "w", runId: "r" });
      expect(t.status).toBe(201);
      expect((await second.c.step(t.id, { name: "done" })).body).toEqual({
        status: "reused",
        value: 1,
      });
      expect(
        (await second.c.step(t.id, { name: "compute" })).body,
      ).toMatchObject({ status: "execute", attempt: 2 });
      const email = await second.c.step(t.id, {
        name: "email",
        sideEffect: "reuse-result",
      });
      expect(email.body.error?.code).toBe("SIDE_EFFECT_UNCERTAIN");
    } finally {
      second.child.kill("SIGKILL");
    }
  });

  it("requires the token when one is set", async () => {
    const c = await gateway({ token: "s3cret" });
    expect((await c.start({ workflow: "w", runId: "r" })).status).toBe(201);
    const anon = client(c.base);
    expect((await anon.call("GET", "/v1/health")).body).toEqual({ ok: true });
    const r = await anon.start({ workflow: "w", runId: "r2" });
    expect([r.status, r.body.error?.code]).toEqual([401, "UNAUTHORIZED"]);
    expect(
      (await client(c.base, "wrong").start({ workflow: "w", runId: "r2" }))
        .status,
    ).toBe(401);
  });

  it("rejects malformed requests with a code", async () => {
    const c = await gateway({ maxBodyBytes: 1000 });
    const codes = async (p: Promise<{ status: number; body: Json }>) => {
      const r = await p;
      return [r.status, r.body.error?.code];
    };
    expect(await codes(c.post("/v1/sessions", "{nope"))).toEqual([
      400,
      "BAD_REQUEST",
    ]);
    expect(await codes(c.post("/v1/sessions", "[1]"))).toEqual([
      400,
      "BAD_REQUEST",
    ]);
    expect(
      await codes(
        c.post("/v1/sessions", { workflow: "w", runId: "r", run_id: 1 }),
      ),
    ).toEqual([400, "BAD_REQUEST"]);
    expect(
      await codes(
        c.post("/v1/sessions", { workflow: "w", runId: "r", version: 2 }),
      ),
    ).toEqual([400, "BAD_REQUEST"]);
    expect(await codes(c.post("/v1/sessions", { workflow: "w" }))).toEqual([
      400,
      "INVALID_ARGUMENT",
    ]);
    expect(
      await codes(
        c.post("/v1/sessions", { workflow: "w", runId: "r", forkFrom: "" }),
      ),
    ).toEqual([400, "INVALID_ARGUMENT"]);
    expect(
      await codes(
        c.post("/v1/sessions", { workflow: "x".repeat(2000), runId: "r" }),
      ),
    ).toEqual([413, "PAYLOAD_TOO_LARGE"]);
    expect(await codes(c.call("GET", "/v2/x"))).toEqual([404, "NOT_FOUND"]);
    expect(await codes(c.call("GET", "/v1/sessions"))).toEqual([
      404,
      "NOT_FOUND",
    ]);
    expect(
      await codes(c.post("/v1/sessions/nope/steps", { name: "a" })),
    ).toEqual([404, "NOT_FOUND"]);

    const s = await c.start({ workflow: "w", runId: "r", version: null });
    expect(s.body).toMatchObject({ workflow: "w", runId: "r", version: "0" });
    const at = (p: string) => `/v1/sessions/${s.id}${p}`;
    expect(await codes(c.post(at("/bogus")))).toEqual([404, "NOT_FOUND"]);
    expect(await codes(c.post(at("/heartbeat"), { x: 1 }))).toEqual([
      400,
      "BAD_REQUEST",
    ]);
    expect(
      await codes(c.step(s.id, { name: "a", side_effect: "reuse-result" })),
    ).toEqual([400, "BAD_REQUEST"]);
    expect(await codes(c.step(s.id, { name: "b", timeoutMs: -1 }))).toEqual([
      400,
      "INVALID_ARGUMENT",
    ]);
    expect(await codes(c.complete(s.id, "zz", 1))).toEqual([
      409,
      "STEP_NOT_RUNNING",
    ]);
    await c.step(s.id, { name: "a", input: null });
    expect(await codes(c.complete(s.id, "a", 1, [1]))).toEqual([
      400,
      "BAD_REQUEST",
    ]);
    expect(await codes(c.fail(s.id, "a", ""))).toEqual([400, "BAD_REQUEST"]);
    expect(
      await codes(
        c.post(at("/steps/fail"), { name: "a", error: "x", fatal: "yes" }),
      ),
    ).toEqual([400, "BAD_REQUEST"]);
    await c.complete(s.id, "a", 1, null);
    expect(await codes(c.post(at("/fail"), {}))).toEqual([400, "BAD_REQUEST"]);
    expect(() =>
      createGateway({ dbPath: ":memory:", sessionTtlMs: 0 }),
    ).toThrow(/sessionTtlMs/);
  });

  it("reports store failures as 500 and close() abandons open sessions", async () => {
    const real = new SqliteStore(":memory:");
    const store = new Proxy(real, {
      get(t, p) {
        if (p === "getRun")
          return () => Promise.reject(new Error("disk on fire"));
        const v = Reflect.get(t, p, t);
        return typeof v === "function" ? v.bind(t) : v;
      },
    });
    const g = createGateway({ store });
    const { port } = await g.listen();
    const c = client(`http://127.0.0.1:${port}`);
    const r = await c.call("GET", "/v1/runs/w/r");
    expect([r.status, r.body.error]).toEqual([
      500,
      { code: "INTERNAL", message: "Error: disk on fire" },
    ]);
    const s = await c.start({ workflow: "w", runId: "r" });
    await c.step(s.id, { name: "a", sideEffect: "reuse-result" });
    await g.close();
    // The caller's store stays open, the run was released, the effect left uncertain.
    const node = new Crukx({ store: real });
    await expect(
      node.workflow("w", { runId: "r" }, (ctx) =>
        ctx.step("a", { sideEffect: "reuse-result" }, () => 1),
      ),
    ).rejects.toMatchObject({ code: "SIDE_EFFECT_UNCERTAIN" });
    node.close();
  });
});
