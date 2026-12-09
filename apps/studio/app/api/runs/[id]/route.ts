import { client, isRunId, visitor } from "../../../../lib/server";
import type { StepName, StepResult } from "../../../../lib/story";
import { WORKFLOW, measured } from "../../../../lib/workflow";

/** A visitor's own run as saved, for showing it again after a reload. Executes nothing. */
export async function GET(
  _request: Request,
  { params }: { params: Promise<{ id: string }> },
) {
  const { id } = await params;
  const tenant = await visitor(false);
  const report =
    tenant && isRunId(id)
      ? await client(tenant).getRun(WORKFLOW, id)
      : undefined;
  if (!report) return Response.json({ error: "Not found." }, { status: 404 });
  const steps: StepResult[] = report.steps.flatMap((s) =>
    s.status === "completed" && s.output
      ? [
          {
            step: s.name as StepName,
            text: JSON.parse(s.output).value,
            source: s.attempts === 0 ? "branched" : "resumed",
            ...measured(s.durationMs, s.usage),
          },
        ]
      : [],
  );
  return Response.json(
    { completed: report.run.status === "completed", steps },
    { headers: { "Cache-Control": "no-store" } },
  );
}
