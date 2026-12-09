import type { Crukx, CrukxEvent, Usage } from "@crukxdev/sdk";
import {
  ENDINGS,
  type Ending,
  PREMISES,
  type Premise,
  type StepName,
  type StepResult,
} from "./story";

export interface Generated {
  text: string;
  usage: Usage;
}
export type Generate = (
  model: string,
  prompt: string,
  signal: AbortSignal,
) => Promise<Generated>;

export const WORKFLOW = "story";

const tokens = (u: Usage | null) =>
  u?.inputTokens === undefined && u?.outputTokens === undefined
    ? null
    : (u.inputTokens ?? 0) + (u.outputTokens ?? 0);

export const measured = (durationMs: number | null, u: Usage | null) => ({
  durationMs,
  tokens: tokens(u),
  costUsd: u?.costUsd ?? null,
});

export interface StoryOptions {
  runId: string;
  forkFrom?: string;
  premise: Premise;
  ending: Ending;
  model: string;
  signal: AbortSignal;
  generate: Generate;
  onStart(step: StepName): void;
  onResult(result: StepResult): void;
}

/**
 * Four model calls in sequence. Only the last one depends on the chosen ending, so branching to
 * another ending reuses the first three. `connect` receives the event handler for the Crukx client.
 */
export async function writeStory(
  connect: (onEvent: (e: CrukxEvent) => void) => Crukx,
  o: StoryOptions,
) {
  const seen = new Map<string, Omit<StepResult, "step" | "text">>();
  const crukx = connect((e) => {
    if (e.type === "step.executed") {
      seen.set(e.step, {
        source: "executed",
        ...measured(e.durationMs, e.usage),
      });
    } else if (e.type === "step.reused") {
      seen.set(e.step, {
        source: e.fromRunId === o.runId ? "resumed" : "branched",
        ...measured(e.avoided.durationMs, e.avoided.usage),
      });
    }
  });

  await crukx.workflow(
    WORKFLOW,
    { runId: o.runId, forkFrom: o.forkFrom },
    async (ctx) => {
      const call = async (step: StepName, prompt: string) => {
        const text = await ctx.step(
          step,
          { input: { model: o.model, prompt } },
          async (s) => {
            o.signal.throwIfAborted();
            o.onStart(step);
            const r = await o.generate(o.model, prompt, o.signal);
            s.reportUsage(r.usage);
            return r.text;
          },
        );
        const how = seen.get(step);
        if (how) o.onResult({ step, text, ...how });
        return text;
      };

      const outline = await call(
        "outline",
        `Plan a very short story in three plain sentences: the situation, what the main character wants, and what stands in the way. Do not decide the ending.\n\nPremise: ${PREMISES[o.premise]}`,
      );
      const opening = await call(
        "opening",
        `Write the opening paragraph of this story, about 70 words, concrete and unhurried. Return only the paragraph.\n\nPlan: ${outline}`,
      );
      const turn = await call(
        "turn",
        `Write the next paragraph, about 70 words, in which something changes. Do not resolve the story. Return only the paragraph.\n\nPlan: ${outline}\n\nSo far: ${opening}`,
      );
      await call(
        "ending",
        `Write the final paragraph, about 70 words. Tone: ${ENDINGS[o.ending]}. Return only the paragraph.\n\nPlan: ${outline}\n\nSo far: ${opening}\n\n${turn}`,
      );
    },
  );
}
