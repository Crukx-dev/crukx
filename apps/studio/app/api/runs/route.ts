import { CrukxError } from "@crukxdev/sdk";
import { after } from "next/server";
import { purgeOldRuns } from "../../../lib/db";
import { LimitError } from "../../../lib/limits";
import {
  MODEL,
  client,
  databaseUrl,
  generate,
  isRateLimit,
  isRunId,
  limiter,
  visitor,
} from "../../../lib/server";
import {
  ENDINGS,
  type Ending,
  PREMISES,
  type Premise,
  type StreamMessage,
} from "../../../lib/story";
import { writeStory } from "../../../lib/workflow";

export const maxDuration = 60;

const refuse = (status: number, error: string) =>
  Response.json({ error }, { status });

/**
 * Starts, resumes or branches a run: the same call for all three. The run id decides.
 * Streams one JSON message per line. Closing the request interrupts the run.
 */
export async function POST(request: Request) {
  const site = request.headers.get("sec-fetch-site");
  if (site && site !== "same-origin") return refuse(403, "Cross-site request.");
  if (!request.headers.get("content-type")?.startsWith("application/json"))
    return refuse(415, "Expected JSON.");
  const body = await request.json().catch(() => null);
  const { runId, forkFrom, premise, ending } = body ?? {};
  if (
    !isRunId(runId) ||
    (forkFrom !== undefined && !isRunId(forkFrom)) ||
    !Object.hasOwn(PREMISES, premise) ||
    !Object.hasOwn(ENDINGS, ending)
  )
    return refuse(400, "Invalid request.");

  const use = limiter(request.headers);
  try {
    await use("request");
  } catch (e) {
    if (e instanceof LimitError)
      return refuse(429, "Too many requests today. Try again tomorrow.");
    throw e;
  }
  if (databaseUrl) {
    const url = databaseUrl;
    after(() =>
      purgeOldRuns(url).catch((e) => console.error("purge failed:", e.name)),
    );
  }
  const tenant = (await visitor(true)) as string;

  const interrupt = new AbortController();
  const stop = () => interrupt.abort();
  request.signal.addEventListener("abort", stop);
  const encoder = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const send = (message: StreamMessage) => {
        if (!interrupt.signal.aborted)
          controller.enqueue(encoder.encode(`${JSON.stringify(message)}\n`));
      };
      const work = writeStory((onEvent) => client(tenant, onEvent), {
        runId,
        forkFrom,
        premise: premise as Premise,
        ending: ending as Ending,
        model: MODEL,
        signal: interrupt.signal,
        generate: async (...args) => {
          // Only here, so reusing a saved step never counts.
          await use("call");
          return generate(...args);
        },
        onStart: (step) => send({ type: "started", step }),
        onResult: (result) => send({ type: "step", result }),
      })
        .then(
          () => send({ type: "done" }),
          (e: unknown) => {
            if (interrupt.signal.aborted) return;
            const code = e instanceof CrukxError ? e.code : undefined;
            if (code === "RUN_IN_PROGRESS") return send({ type: "busy" });
            if (e instanceof LimitError) return send({ type: e.limited });
            if (isRateLimit(e)) return send({ type: "limited" });
            // Details stay in the server log.
            console.error("run failed:", e);
            send({ type: "failed" });
          },
        )
        .finally(() => {
          if (!interrupt.signal.aborted) controller.close();
        });
      // Keeps the function alive after an interrupt until the run's state is saved.
      after(() => work);
    },
    cancel: stop,
  });
  return new Response(stream, {
    headers: {
      "Content-Type": "application/x-ndjson; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}
