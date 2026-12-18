import { generateText, tool } from "ai";
import { MockLanguageModelV4 } from "ai/test";
import { describe, expect, it } from "vitest";
import { z } from "zod";
import { generateTextStep } from "../src/ai.js";
import {
  Crukx,
  type CrukxEvent,
  InvalidArgumentError,
  NonSerializableError,
} from "../src/index.js";

// The real AI SDK with its own mock model: only the network call is replaced.
const mock = (modelId = "m1", text = "hello") =>
  new MockLanguageModelV4({
    provider: "test",
    modelId,
    doGenerate: {
      content: [{ type: "text", text }],
      finishReason: { unified: "stop", raw: "stop" },
      usage: {
        inputTokens: {
          total: 12,
          noCache: 12,
          cacheRead: undefined,
          cacheWrite: undefined,
        },
        outputTokens: { total: 3, text: 3, reasoning: undefined },
      },
      warnings: [],
    },
  });

function setup() {
  const events: CrukxEvent[] = [];
  const crukx = new Crukx({
    dbPath: ":memory:",
    onEvent: (e) => events.push(e),
  });
  const run = (
    options: Parameters<typeof generateText>[0],
    step?: { version?: string },
  ) =>
    crukx.workflow("wf", { runId: "r" }, (ctx) =>
      generateTextStep(ctx, "llm", generateText, options, step),
    );
  return { events, run };
}

describe("generateTextStep", () => {
  it("records text and real usage, and reuses it without calling the model", async () => {
    const { events, run } = setup();
    const model = mock();
    const expected = {
      text: "hello",
      finishReason: "stop",
      usage: { inputTokens: 12, outputTokens: 3 },
    };
    expect(await run({ model, prompt: "hi" })).toEqual(expected);
    expect(await run({ model, prompt: "hi" })).toEqual(expected);
    expect(model.doGenerateCalls).toHaveLength(1);
    expect(events.find((e) => e.type === "step.reused")).toMatchObject({
      avoided: {
        usage: {
          inputTokens: 12,
          outputTokens: 3,
          model: "m1",
          provider: "test",
        },
      },
    });
  });

  it("re-executes when model, prompt, settings or version change", async () => {
    const { run } = setup();
    const a = mock("m1");
    const b = mock("m2");
    await run({ model: a, prompt: "hi" });
    await run({ model: b, prompt: "hi" });
    expect(b.doGenerateCalls).toHaveLength(1);
    await run({ model: b, prompt: "bye" });
    await run({ model: b, prompt: "bye", temperature: 0.5 });
    await run({ model: b, prompt: "bye", temperature: 0.5 }, { version: "2" });
    expect(b.doGenerateCalls).toHaveLength(4);
  });

  it("ignores options that do not affect the result", async () => {
    const { run } = setup();
    const model = mock();
    await run({ model, prompt: "hi" });
    await run({
      model,
      prompt: "hi",
      maxRetries: 5,
      headers: { authorization: "secret" },
      abortSignal: new AbortController().signal,
      onStepFinish: () => {},
    });
    expect(model.doGenerateCalls).toHaveLength(1);
  });

  it("refuses tools before calling the model", async () => {
    const { run } = setup();
    const model = mock();
    const search = tool({
      description: "search",
      inputSchema: z.object({ q: z.string() }),
      execute: async () => "result",
    });
    await expect(
      run({ model, prompt: "hi", tools: { search } } as never),
    ).rejects.toThrow(NonSerializableError);
    expect(model.doGenerateCalls).toHaveLength(0);
  });

  it("accepts model id strings, tolerates missing usage, rejects unknown models", async () => {
    const { events } = setup();
    const crukx = new Crukx({
      dbPath: ":memory:",
      onEvent: (e) => events.push(e),
    });
    const usage = { inputTokens: undefined, outputTokens: undefined };
    const fake = async (_: { model: unknown }) => ({
      text: "t",
      finishReason: "stop",
      usage,
    });
    const run = (model: unknown) =>
      crukx.workflow("wf", { runId: "r" }, (ctx) =>
        generateTextStep(ctx, "s", fake, { model }),
      );
    expect(await run("openai/gpt-x")).toEqual({
      text: "t",
      finishReason: "stop",
      usage: {},
    });
    expect(events.find((e) => e.type === "step.executed")).toMatchObject({
      usage: { model: "openai/gpt-x" },
    });
    await expect(run({})).rejects.toThrow(InvalidArgumentError);
  });

  it("cancels the model call when the step times out", async () => {
    const crukx = new Crukx({ dbPath: ":memory:" });
    const mine = new AbortController();
    let seen: AbortSignal | undefined;
    const hang = (o: { model: unknown; abortSignal?: AbortSignal }) => {
      seen = o.abortSignal;
      return new Promise<never>(() => {});
    };
    await expect(
      crukx.workflow("wf", { runId: "r" }, (ctx) =>
        generateTextStep(
          ctx,
          "slow",
          hang,
          { model: "m", abortSignal: mine.signal },
          { timeoutMs: 20 },
        ),
      ),
    ).rejects.toThrow("did not complete within 20 ms");
    expect(seen?.aborted).toBe(true);
    // The caller's own signal still cancels it too, and is not aborted by Crukx.
    expect(mine.signal.aborted).toBe(false);
  });
});
