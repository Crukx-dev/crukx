import { type Server, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Crukx } from "../src/index.js";

type Sent = { id: string; type: string; error?: string };
type Batch = { auth?: string; text: string; events: Sent[] };
let server: Server;
let batches: Batch[];
let status: number;
let hang: boolean;

beforeEach(async () => {
  batches = [];
  status = 202;
  hang = false;
  server = createServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    batches.push({
      auth: req.headers.authorization,
      text,
      events: JSON.parse(text).events,
    });
    if (!hang) res.writeHead(status).end("{}");
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  vi.stubEnv(
    "CRUKX_API_URL",
    `http://127.0.0.1:${(server.address() as AddressInfo).port}/`,
  );
  vi.stubEnv("CRUKX_API_KEY", "");
});
afterEach(() => {
  server.closeAllConnections();
  server.close();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

const batch = (i: number): Batch => {
  const b = batches[i];
  if (!b) throw new Error(`batch ${i} was not sent`);
  return b;
};
const open = (apiKey?: string) =>
  new Crukx({ dbPath: ":memory:", apiKey, tenant: "TENANT" });

test("a run is delivered before workflow() returns, with what reuse avoided", async () => {
  const crukx = open("crukx_sdk_test");
  const run = () =>
    crukx.workflow("w", { runId: "r", version: "2" }, (ctx) =>
      ctx.step("a", {}, (s) => {
        s.reportUsage({
          inputTokens: 5,
          outputTokens: 7,
          costUsd: 0.1,
          model: "m",
        });
        return 1;
      }),
    );
  await run();
  expect(batches).toHaveLength(1);
  expect(batch(0).auth).toBe("Bearer crukx_sdk_test");
  expect(JSON.parse(batch(0).text).schema).toBe("crukx.sdk/v1");
  expect(batch(0).events.map((e) => e.type)).toEqual([
    "run.started",
    "step.executed",
    "run.completed",
  ]);
  await run();
  expect(batch(1).events[1]).toMatchObject({
    type: "step.reused",
    workflow: "w",
    version: "2",
    runId: "r",
    step: "a",
    inputTokens: 5,
    outputTokens: 7,
    costUsd: 0.1,
    model: "m",
  });
  const ids = batches.flatMap((b) => b.events.map((e) => e.id));
  expect(new Set(ids).size).toBe(6);
});

test("inputs, results, error messages and the tenant are never sent", async () => {
  const crukx = open("k");
  const fail = (runId: string, e: unknown) =>
    crukx
      .workflow("w", { runId }, async (ctx) => {
        await ctx.step("ok", { input: "SECRET" }, () => "SECRET");
        await ctx.step("bad", {}, () => {
          throw e;
        });
      })
      .catch(() => {});
  await fail("1", new TypeError("SECRET"));
  await fail("2", "SECRET: text");
  const sent = batches.map((b) => b.text).join();
  expect(sent).not.toContain("SECRET");
  expect(sent).not.toContain("TENANT");
  expect(batch(0).events.at(-1)?.error).toBe("TypeError");
  expect(batch(1).events.at(-1)?.error).toBe("Error");
});

test("nothing is sent without a key", async () => {
  await open().workflow("w", { runId: "r" }, async () => 1);
  expect(batches).toEqual([]);
});

test("the key can come from the environment, and an empty option turns it off", async () => {
  vi.stubEnv("CRUKX_API_KEY", "from-env");
  await open("").workflow("w", { runId: "r" }, async () => 1);
  expect(batches).toEqual([]);
  await open().workflow("w", { runId: "r" }, async () => 1);
  expect(batch(0).auth).toBe("Bearer from-env");
});

test("a rejected key warns once without showing it, and runs keep working", async () => {
  status = 401;
  const log = vi.spyOn(console, "error").mockImplementation(() => {});
  const crukx = open("crukx_sdk_private");
  expect(await crukx.workflow("w", { runId: "1" }, async () => 1)).toBe(1);
  expect(await crukx.workflow("w", { runId: "2" }, async () => 2)).toBe(2);
  expect(batches).toHaveLength(1);
  expect(log).toHaveBeenCalledOnce();
  expect(String(log.mock.calls[0])).toMatch(/not accepted/);
  expect(String(log.mock.calls[0])).not.toContain("crukx_sdk_private");
});

test("a dashboard that hangs delays one run by about 3 s, not the next", async () => {
  hang = true;
  vi.spyOn(console, "error").mockImplementation(() => {});
  const crukx = open("k");
  let t = Date.now();
  await crukx.workflow("w", { runId: "1" }, async () => 1);
  expect(Date.now() - t).toBeLessThan(6_000);
  t = Date.now();
  await crukx.workflow("w", { runId: "2" }, async () => 1);
  expect(Date.now() - t).toBeLessThan(500);
});

test("a failed workflow still throws its own error", async () => {
  server.closeAllConnections();
  server.close();
  vi.spyOn(console, "error").mockImplementation(() => {});
  await expect(
    open("k").workflow("w", { runId: "r" }, async () => {
      throw new RangeError("mine");
    }),
  ).rejects.toThrow("mine");
});

test("large runs are split into batches of 200", async () => {
  await open("k").workflow("w", { runId: "r" }, async (ctx) => {
    for (let i = 0; i < 300; i++) await ctx.step(`s${i}`, {}, () => i);
  });
  expect(Math.max(...batches.map((b) => b.events.length))).toBeLessThanOrEqual(
    200,
  );
  expect(batches.flatMap((b) => b.events)).toHaveLength(302);
});
