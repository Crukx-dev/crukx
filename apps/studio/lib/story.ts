// Shared by the browser and the server. Visitors choose from these lists and never send text to
// the model, so a public demo cannot be used as a free chatbot or be made to store someone's data.
export const PREMISES = {
  lighthouse:
    "A lighthouse keeper finds that the lamp has been answering passing ships in a code nobody taught it.",
  archive:
    "An archivist repairing water-damaged letters discovers one addressed to them, dated next winter.",
  train:
    "The last night train stops at a station that closed forty years ago, and one passenger gets off.",
  orchard:
    "Two sisters inherit an orchard where each tree fruits only after someone tells it a true story.",
} as const;

export const ENDINGS = {
  hopeful: "hopeful, earned rather than sweet",
  unsettling: "quietly unsettling, with one question left open",
  funny: "dry and funny, without undercutting the characters",
} as const;

export const STEPS = ["outline", "opening", "turn", "ending"] as const;

export type Premise = keyof typeof PREMISES;
export type Ending = keyof typeof ENDINGS;
export type StepName = (typeof STEPS)[number];

/** Numbers come from the provider and the clock. Null means it was not reported. */
export interface StepResult {
  step: StepName;
  text: string;
  /** "executed" now, "resumed" from this run's saved result, "branched" from another run. */
  source: "executed" | "resumed" | "branched";
  durationMs: number | null;
  tokens: number | null;
  costUsd: number | null;
}

export type StreamMessage =
  | { type: "started"; step: StepName }
  | { type: "step"; result: StepResult }
  | { type: "done" | "busy" | "limited" | "visitor" | "everyone" | "failed" };
