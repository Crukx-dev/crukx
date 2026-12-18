import type { WorkflowContext } from "./crukx.js";
import { InvalidArgumentError } from "./errors.js";

/** The parts of the AI SDK's `generateText` result this module reads. */
interface TextResult {
  readonly text: string;
  readonly finishReason: string;
  readonly usage: TokenUsage;
  readonly totalUsage?: TokenUsage;
}
interface TokenUsage {
  readonly inputTokens: number | undefined;
  readonly outputTokens: number | undefined;
}

export interface GenerateTextStepResult {
  text: string;
  finishReason: string;
  /** As reported by the provider; absent when it reported nothing. */
  usage: { inputTokens?: number; outputTokens?: number };
}

/** Options that control how the call runs, not what it produces. `headers` may hold secrets. */
const NOT_INPUT = new Set([
  "abortSignal",
  "experimental_telemetry",
  "headers",
  "maxRetries",
  "telemetry",
  "timeout",
]);

/**
 * Run the AI SDK's `generateText` as a Crukx step: the model and every option that affects the
 * result become the step input, and reported token usage feeds telemetry.
 *
 * ```ts
 * const { text } = await generateTextStep(ctx, "research", generateText, { model, prompt });
 * ```
 *
 * Options that cannot be part of the input (tools, `output`, `stopWhen`, binary messages) throw
 * NonSerializableError before the model is called: Crukx cannot tell when they change, and tools
 * may have side effects. Use `ctx.step` with an explicit `input` for those.
 */
export async function generateTextStep<O extends { model: unknown }>(
  ctx: WorkflowContext,
  name: string,
  generateText: (options: O) => PromiseLike<TextResult>,
  options: O,
  step: { version?: string; timeoutMs?: number } = {},
): Promise<GenerateTextStepResult> {
  const { provider, modelId } = identify(options.model);
  const input: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(options)) {
    const callback = /^(experimental_)?on[A-Z]/.test(key);
    if (!callback && !NOT_INPUT.has(key)) input[key] = value;
  }
  input.model = { provider, modelId };

  return ctx.step(name, { ...step, input }, async (s) => {
    // The step's signal is aborted on `timeoutMs`, so a timed-out call is cancelled.
    const own = (options as { abortSignal?: AbortSignal }).abortSignal;
    const r = await generateText({
      ...options,
      abortSignal: own ? AbortSignal.any([own, s.signal]) : s.signal,
    });
    // totalUsage covers every model call of the generation where the SDK version has it.
    const { inputTokens, outputTokens } = r.totalUsage ?? r.usage;
    const usage = {
      ...(inputTokens === undefined ? {} : { inputTokens }),
      ...(outputTokens === undefined ? {} : { outputTokens }),
    };
    s.reportUsage({
      ...usage,
      model: modelId,
      ...(provider === undefined ? {} : { provider }),
    });
    return { text: r.text, finishReason: r.finishReason, usage };
  });
}

function identify(model: unknown): { provider?: string; modelId: string } {
  if (typeof model === "string" && model) return { modelId: model };
  if (typeof model === "object" && model !== null) {
    const { provider, modelId } = model as Record<string, unknown>;
    if (typeof provider === "string" && typeof modelId === "string")
      return { provider, modelId };
  }
  throw new InvalidArgumentError(
    "model must be a model id string or an AI SDK language model",
  );
}
