"use client";

import { useEffect, useRef, useState } from "react";
import {
  ENDINGS,
  type Ending,
  PREMISES,
  type Premise,
  STEPS,
  type StepName,
  type StepResult,
  type StreamMessage,
} from "../lib/story";

type Status = "new" | "running" | "waiting" | "interrupted" | "done" | "failed";
interface Run {
  id: string;
  forkFrom?: string;
  premise: Premise;
  ending: Ending;
  status: Status;
  active?: StepName;
  steps: Partial<Record<StepName, StepResult>>;
  error?: string;
}
type Saved = Pick<Run, "id" | "forkFrom" | "premise" | "ending">;

const KEY = "crukx-studio-runs";
const LABEL: Record<StepName, string> = {
  outline: "Outline",
  opening: "Opening",
  turn: "Turn",
  ending: "Ending",
};
const SOURCE = {
  executed: "Generated",
  resumed: "Saved, reused",
  branched: "Reused from the first story",
};
const STATUS: Record<Status, string> = {
  new: "",
  running: "Writing",
  waiting: "Waiting for the interrupted run to let go",
  interrupted: "Interrupted. Finished steps are saved.",
  done: "Finished",
  failed: "Stopped",
};
const LIMITED: Record<string, string> = {
  limited:
    "The AI provider is limiting requests. Finished steps are saved; resume in a minute.",
  visitor:
    "You have used today's AI calls for this demo. Finished steps are saved; resume tomorrow.",
  everyone:
    "The demo has used today's AI calls. Finished steps are saved; resume tomorrow.",
};
const title = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);

const ms = (n: number | null) =>
  n === null ? "not reported" : `${(n / 1000).toFixed(1)} s`;
const usd = (n: number | null) =>
  n === null ? "not reported" : `$${n.toFixed(6)}`;
const sum = (
  steps: StepResult[],
  field: "durationMs" | "tokens" | "costUsd",
) => {
  const known = steps.map((s) => s[field]).filter((n) => n !== null);
  return known.length ? known.reduce((a, b) => a + b, 0) : null;
};

export function Studio() {
  const [premise, setPremise] = useState<Premise>("lighthouse");
  const [ending, setEnding] = useState<Ending>("hopeful");
  const [runs, setRuns] = useState<Run[]>([]);
  const [shown, setShown] = useState<string>();
  const request = useRef<AbortController>(null);
  const run = runs.find((r) => r.id === shown);
  const busy = runs.some(
    (r) => r.status === "running" || r.status === "waiting",
  );

  const patch = (id: string, change: (r: Run) => Partial<Run>) =>
    setRuns((all) =>
      all.map((r) => (r.id === id ? { ...r, ...change(r) } : r)),
    );

  // After a reload, show saved runs again. Only ids and choices are kept in the browser.
  useEffect(() => {
    let saved: Saved[] = [];
    try {
      saved = JSON.parse(localStorage.getItem(KEY) ?? "[]");
    } catch {}
    (async () => {
      const found = await Promise.all(
        saved.map(async (s): Promise<Run | undefined> => {
          const r = await fetch(`/api/runs/${s.id}`).catch(() => undefined);
          if (!r?.ok) return undefined;
          const body: { completed: boolean; steps: StepResult[] } =
            await r.json();
          return {
            ...s,
            status: body.completed ? "done" : "interrupted",
            steps: Object.fromEntries(body.steps.map((x) => [x.step, x])),
          };
        }),
      );
      const list = found.filter((r) => r !== undefined);
      if (!list.length) return;
      setRuns((now) => (now.length ? now : list));
      setShown((now) => now ?? list.at(-1)?.id);
    })();
    return () => request.current?.abort();
  }, []);

  useEffect(() => {
    if (!runs.length) return;
    try {
      localStorage.setItem(
        KEY,
        JSON.stringify(
          runs.map(({ id, forkFrom, premise, ending }) => ({
            id,
            forkFrom,
            premise,
            ending,
          })),
        ),
      );
    } catch {}
  }, [runs]);

  async function execute(r: Saved) {
    const stop = new AbortController();
    request.current = stop;
    const fail = (error: string) =>
      patch(r.id, () => ({ status: "failed", active: undefined, error }));
    patch(r.id, () => ({
      status: "running",
      steps: {},
      active: undefined,
      error: undefined,
    }));
    try {
      // An interrupted run stays locked until the server has saved its state.
      for (const deadline = Date.now() + 45_000; ; ) {
        const last = await stream(r, stop.signal);
        if (last === "done")
          return patch(r.id, () => ({ status: "done", active: undefined }));
        if (last && last in LIMITED) return fail(LIMITED[last] as string);
        if (last !== "busy" || Date.now() > deadline)
          return fail(
            "This run stopped early. Finished steps are saved; resume to continue.",
          );
        patch(r.id, () => ({ status: "waiting" }));
        await new Promise((next) => setTimeout(next, 1000));
        stop.signal.throwIfAborted();
      }
    } catch (e) {
      if (stop.signal.aborted)
        patch(r.id, () => ({ status: "interrupted", active: undefined }));
      else fail(e instanceof Refused ? e.message : "The connection was lost.");
    }
  }

  async function stream(r: Saved, signal: AbortSignal) {
    const { id: runId, forkFrom, premise, ending } = r;
    const response = await fetch("/api/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ runId, forkFrom, premise, ending }),
      signal,
    });
    if (!response.ok || !response.body) {
      const body = await response.json().catch(() => ({}));
      throw new Refused(body.error ?? "The server refused the request.");
    }
    let last: string | undefined;
    let buffer = "";
    const reader = response.body
      .pipeThrough(new TextDecoderStream())
      .getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return last;
      buffer += value;
      const lines = buffer.split("\n");
      buffer = lines.pop() ?? "";
      for (const line of lines) {
        const m: StreamMessage = JSON.parse(line);
        last = m.type;
        if (m.type === "started")
          patch(r.id, () => ({ status: "running", active: m.step }));
        if (m.type === "step")
          patch(r.id, (now) => ({
            status: "running",
            active: undefined,
            steps: { ...now.steps, [m.result.step]: m.result },
          }));
      }
    }
  }

  function start(from?: Run, newEnding: Ending = ending) {
    const next: Saved = {
      id: crypto.randomUUID(),
      forkFrom: from?.id,
      premise: from?.premise ?? premise,
      ending: newEnding,
    };
    const fresh: Run = { ...next, status: "new", steps: {} };
    // A new story replaces the old ones; a branch is shown beside its source.
    setRuns((all) => (from ? [...all, fresh] : [fresh]));
    setShown(next.id);
    execute(next);
  }

  const results = run
    ? STEPS.map((s) => run.steps[s]).filter((s) => s !== undefined)
    : [];
  const generated = results.filter((s) => s.source === "executed");
  const reused = results.filter((s) => s.source !== "executed");

  return (
    <section className="studio" aria-label="Story workflow">
      <form
        className="setup"
        onSubmit={(e) => {
          e.preventDefault();
          start();
        }}
      >
        <fieldset disabled={busy}>
          <legend>Premise</legend>
          {(Object.keys(PREMISES) as Premise[]).map((p) => (
            <label key={p} className="premise">
              <input
                type="radio"
                name="premise"
                checked={premise === p}
                onChange={() => setPremise(p)}
              />
              <span>{PREMISES[p]}</span>
            </label>
          ))}
        </fieldset>
        <fieldset disabled={busy} className="endings">
          <legend>Ending</legend>
          {(Object.keys(ENDINGS) as Ending[]).map((e) => (
            <label key={e} className="chip">
              <input
                type="radio"
                name="ending"
                checked={ending === e}
                onChange={() => setEnding(e)}
              />
              <span>{title(e)}</span>
            </label>
          ))}
        </fieldset>
        <button
          type="submit"
          className={runs.length ? "ring" : "primary"}
          disabled={busy}
        >
          {runs.length ? "Write a new story" : "Write the story"}
        </button>
      </form>

      <div className="sheet">
        {runs.length > 1 && (
          <div className="tabs">
            {runs.map((r) => (
              <button
                key={r.id}
                type="button"
                aria-pressed={r.id === shown}
                onClick={() => setShown(r.id)}
              >
                {title(r.ending)} ending
              </button>
            ))}
          </div>
        )}

        <div className="controls">
          <output>
            {run ? (run.error ?? STATUS[run.status]) : "No story yet."}
          </output>
          {run && (run.status === "running" || run.status === "waiting") && (
            <button
              type="button"
              className="primary"
              onClick={() => request.current?.abort()}
            >
              Interrupt
            </button>
          )}
          {run &&
            !busy &&
            (run.status === "interrupted" || run.status === "failed") && (
              <button
                type="button"
                className="primary"
                onClick={() => execute(run)}
              >
                Resume
              </button>
            )}
        </div>

        <ol className="steps">
          {STEPS.map((s) => {
            const r = run?.steps[s];
            const state =
              r?.source ?? (run?.active === s ? "active" : "pending");
            return (
              <li key={s} data-state={state}>
                <div className="meta">
                  <h2>{LABEL[s]}</h2>
                  <p className="tag">
                    {r
                      ? SOURCE[r.source]
                      : state === "active"
                        ? "Generating"
                        : "Not written"}
                  </p>
                  {r && (
                    <p className="numbers">
                      {ms(r.durationMs)}
                      <br />
                      {r.tokens ?? "unknown"} tokens
                      <br />
                      {usd(r.costUsd)}
                    </p>
                  )}
                </div>
                <p className="text">{r?.text}</p>
              </li>
            );
          })}
        </ol>

        {results.length > 0 && (
          <dl className="totals">
            <Total name="Generated" steps={generated} />
            <Total name="Reused, not paid again" steps={reused} reused />
          </dl>
        )}

        {run?.status === "done" && !busy && (
          <div className="branch">
            <p>Give this story another ending</p>
            {(Object.keys(ENDINGS) as Ending[])
              .filter(
                (e) =>
                  !runs.some(
                    (r) => r.ending === e && r.premise === run.premise,
                  ),
              )
              .map((e) => (
                <button
                  key={e}
                  type="button"
                  className="ring"
                  onClick={() => start(run, e)}
                >
                  {title(e)}
                </button>
              ))}
            <button type="button" className="ring" onClick={() => execute(run)}>
              Run it again
            </button>
          </div>
        )}
      </div>
    </section>
  );
}

class Refused extends Error {}

function Total({
  name,
  steps,
  reused,
}: { name: string; steps: StepResult[]; reused?: boolean }) {
  return (
    <div className={reused ? "reused" : undefined}>
      <dt>{name}</dt>
      <dd>
        <strong>
          {steps.length} {steps.length === 1 ? "call" : "calls"}
        </strong>
        {steps.length > 0 && (
          <span>
            {ms(sum(steps, "durationMs"))}, {sum(steps, "tokens") ?? "unknown"}{" "}
            tokens, {usd(sum(steps, "costUsd"))}
          </span>
        )}
      </dd>
    </div>
  );
}
