import { randomUUID } from "node:crypto";
import { Crukx, SqliteStore } from "@crukxdev/sdk";
import { beforeEach, describe, expect, it } from "vitest";
import type { Ending, StepResult } from "../lib/story";
import { type Generate, writeStory } from "../lib/workflow";

let store: SqliteStore;
let calls: string[];
beforeEach(() => {
  store = new SqliteStore(":memory:");
  calls = [];
});

async function write(
  runId: string,
  o: {
    ending?: Ending;
    forkFrom?: string;
    tenant?: string;
    interruptAt?: number;
  } = {},
) {
  const stop = new AbortController();
  const results: StepResult[] = [];
  const generate: Generate = async (_model, prompt, signal) => {
    calls.push(prompt);
    if (calls.length === o.interruptAt) stop.abort();
    signal.throwIfAborted();
    return {
      text: `text ${calls.length}`,
      usage: { inputTokens: 10, outputTokens: 5, costUsd: 0.001 },
    };
  };
  const tenant = o.tenant ?? "a";
  await writeStory((onEvent) => new Crukx({ store, tenant, onEvent }), {
    runId,
    forkFrom: o.forkFrom,
    premise: "train",
    ending: o.ending ?? "hopeful",
    model: "m",
    signal: stop.signal,
    generate,
    onStart: () => {},
    onResult: (r) => results.push(r),
  }).catch((e) => {
    if (!stop.signal.aborted) throw e;
  });
  return results;
}
const sources = (r: StepResult[]) => r.map((s) => s.source);

describe("story workflow", () => {
  it("runs four model calls and reports measured usage", async () => {
    const r = await write(randomUUID());
    expect(sources(r)).toEqual(Array(4).fill("executed"));
    expect(r[0]).toMatchObject({ tokens: 15, costUsd: 0.001 });
    expect(calls).toHaveLength(4);
  });

  it("resumes after an interrupt without repeating finished steps", async () => {
    const id = randomUUID();
    expect(sources(await write(id, { interruptAt: 3 }))).toEqual([
      "executed",
      "executed",
    ]);
    expect(sources(await write(id))).toEqual([
      "resumed",
      "resumed",
      "executed",
      "executed",
    ]);
    expect(calls).toHaveLength(5);
  });

  it("branches to another ending with one new model call", async () => {
    const id = randomUUID();
    const first = await write(id);
    const branch = await write(randomUUID(), {
      forkFrom: id,
      ending: "funny",
    });
    expect(sources(branch)).toEqual([
      "branched",
      "branched",
      "branched",
      "executed",
    ]);
    expect(branch.slice(0, 3).map((s) => s.text)).toEqual(
      first.slice(0, 3).map((s) => s.text),
    );
    expect(calls).toHaveLength(5);
  });

  it("another visitor cannot branch from your run", async () => {
    const id = randomUUID();
    await write(id);
    const r = await write(randomUUID(), { forkFrom: id, tenant: "b" });
    expect(sources(r)).toEqual(Array(4).fill("executed"));
  });
});
