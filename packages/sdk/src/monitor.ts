import { randomUUID } from "node:crypto";
import type { CrukxEvent, Usage } from "./store.js";

const URL_DEFAULT = "https://crukx.dev/api/sdk/events";
const BATCH = 200;
const MAX_QUEUE = 5_000;
const FLUSH_MS = 1_000;
const TIMEOUT_MS = 3_000;
const PAUSE_MS = 30_000;

/**
 * Sends run and step events to the Crukx dashboard. Best effort: an event that cannot be
 * delivered is dropped, and nothing here throws into a workflow.
 */
export class Monitor {
  readonly #key: string;
  readonly #url: string;
  #queue: object[] = [];
  #sending: Promise<void> = Promise.resolve();
  #timer: NodeJS.Timeout | undefined;
  #pausedUntil = 0;
  #warned = false;

  constructor(key: string, url = process.env.CRUKX_API_URL || URL_DEFAULT) {
    this.#key = key;
    this.#url = url;
  }

  add(event: CrukxEvent): void {
    if (Date.now() < this.#pausedUntil || this.#queue.length >= MAX_QUEUE)
      return;
    this.#queue.push(wire(event));
    this.#timer ??= setTimeout(() => void this.flush(), FLUSH_MS).unref();
  }

  /** Resolves when everything queued so far was delivered or dropped. Never rejects. */
  flush(): Promise<void> {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    const events = this.#queue.splice(0);
    this.#sending = this.#sending.then(async () => {
      for (let i = 0; i < events.length; i += BATCH) {
        if (Date.now() < this.#pausedUntil) return;
        await this.#send(events.slice(i, i + BATCH));
      }
    });
    return this.#sending;
  }

  async #send(events: object[]): Promise<void> {
    let problem: string;
    try {
      const res = await fetch(this.#url, {
        method: "POST",
        headers: {
          authorization: `Bearer ${this.#key}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ schema: "crukx.sdk/v1", events }),
        signal: AbortSignal.timeout(TIMEOUT_MS),
      });
      await res.body?.cancel();
      if (res.ok) return;
      problem =
        res.status === 401
          ? "the API key was not accepted"
          : `HTTP ${res.status}`;
    } catch {
      problem = "could not connect";
    }
    // Stop trying for a while, so an outage does not add a delay to every run.
    this.#pausedUntil = Date.now() + PAUSE_MS;
    if (!this.#warned) {
      this.#warned = true;
      console.error(
        `[crukx] monitoring: ${problem}. Workflows are not affected.`,
      );
    }
  }
}

/** Only these fields leave the process: no inputs, results, error messages or tenant. */
function wire(e: CrukxEvent): object {
  let durationMs: number | null | undefined;
  let usage: Usage | null | undefined;
  if (e.type === "step.reused") ({ durationMs, usage } = e.avoided);
  else if (e.type === "step.executed" || e.type === "step.failed")
    ({ durationMs, usage } = e);
  return {
    id: randomUUID(),
    at: e.at,
    type: e.type,
    workflow: e.workflow,
    version: e.version,
    runId: e.runId,
    ...("step" in e && { step: e.step }),
    ...("error" in e && { error: errorType(e.error) }),
    durationMs: durationMs ?? undefined,
    inputTokens: usage?.inputTokens,
    outputTokens: usage?.outputTokens,
    costUsd: usage?.costUsd,
    model: usage?.model,
  };
}

/** "TimeoutError: secret text" -> "TimeoutError". A message can quote a prompt. */
function errorType(error: string): string {
  return /^([A-Za-z_$][\w$]*(?:Error|Exception)):/.exec(error)?.[1] ?? "Error";
}
