/**
 * `crukx dashboard`: a read-only page on localhost over the local state file. No account, no
 * API key, nothing leaves the machine. It binds to 127.0.0.1 only and answers only requests
 * addressed to it by a local host name, so another website cannot read it (DNS rebinding).
 */
import {
  type IncomingMessage,
  type ServerResponse,
  createServer,
} from "node:http";
import type { CrukxEvent } from "@crukxdev/sdk";
import { PAGE } from "./dashboard-page.js";
import { UsageError, counts, openState, parseFlags, plan } from "./runs.js";

export async function dashboard(argv: string[], cwd: string): Promise<number> {
  const flags = parseFlags(argv);
  if (flags.args.length > 0)
    throw new UsageError("usage: crukx dashboard [--port 4545]");
  const port = Number(flags.get("--port") ?? 4545);
  if (!(Number.isInteger(port) && port >= 0 && port <= 65535))
    throw new UsageError("--port must be a port number");
  const state = await openState(flags, cwd);
  if (!state) return 1;
  const { crukx } = state;

  const api = async (url: URL): Promise<[number, unknown]> => {
    const parts = url.pathname
      .split("/")
      .filter(Boolean)
      .map(decodeURIComponent);
    if (parts.length === 2 && parts[1] === "runs") {
      const status = url.searchParams.get("status") || undefined;
      const list = await crukx.listRuns({
        workflow: url.searchParams.get("workflow") || undefined,
        status: status as "running" | "completed" | "failed" | undefined,
        limit: Math.min(Number(url.searchParams.get("limit") || 100), 500),
      });
      const rows = await Promise.all(
        list.map(async (run) => {
          const report = await crukx.getRun(
            run.workflow,
            run.runId,
            run.version,
          );
          return {
            ...run,
            steps: counts(report?.steps ?? []),
            saved: saved(report?.events ?? []),
          };
        }),
      );
      return [200, { tenant: state.tenant, dbPath: state.dbPath, runs: rows }];
    }
    if (parts.length === 4 && parts[1] === "runs") {
      const [, , workflow, runId] = parts as [string, string, string, string];
      const report = await crukx.getRun(
        workflow,
        runId,
        url.searchParams.get("version") ?? "0",
      );
      if (!report) return [404, { error: "no such run" }];
      return [
        200,
        {
          run: report.run,
          saved: saved(report.events),
          steps: report.steps.map(({ output, ...s }) => {
            const [action, why] = plan({ ...s, output });
            return {
              ...s,
              plan: { action, why },
              // A preview only: results can be large.
              preview: output === null ? null : preview(output),
            };
          }),
          events: report.events.slice(-200),
        },
      ];
    }
    return [404, { error: "not found" }];
  };

  const server = createServer((req, res) => {
    handle(req, res).catch((e) =>
      send(res, 500, { error: (e as Error).message }),
    );
  });
  async function handle(req: IncomingMessage, res: ServerResponse) {
    const address = server.address();
    const actual = typeof address === "object" && address ? address.port : port;
    if (!localHost(req.headers.host, actual))
      return send(res, 403, { error: "only local requests" });
    if (req.method !== "GET") return send(res, 405, { error: "read-only" });
    const url = new URL(req.url ?? "/", "http://localhost");
    if (url.pathname === "/") {
      res.writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "content-security-policy":
          "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'",
        "x-frame-options": "DENY",
      });
      return res.end(PAGE);
    }
    if (url.pathname.startsWith("/api/")) {
      const [status, body] = await api(url);
      return send(res, status, body);
    }
    send(res, 404, { error: "not found" });
  }

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => resolve());
  }).catch((e: NodeJS.ErrnoException) => {
    crukx.close();
    throw new UsageError(
      e.code === "EADDRINUSE"
        ? `Port ${port} is in use; try --port 0`
        : `Cannot listen: ${e.message}`,
    );
  });
  const { port: bound } = server.address() as { port: number };
  console.log(
    `crukx dashboard on http://localhost:${bound} (${state.dbPath}, tenant ${state.tenant}). Ctrl+C to stop.`,
  );
  await new Promise<void>((resolve) => {
    for (const signal of ["SIGINT", "SIGTERM"] as const)
      process.once(signal, () => resolve());
  });
  await new Promise<void>((resolve) => {
    server.close(() => resolve());
    server.closeAllConnections();
  });
  crukx.close();
  return 0;
}

/** What reuse avoided in this run, from its step.reused events: provider numbers only. */
function saved(events: CrukxEvent[]) {
  let durationMs = 0;
  let costUsd = 0;
  let tokens = 0;
  let steps = 0;
  for (const e of events) {
    if (e.type !== "step.reused") continue;
    steps++;
    durationMs += e.avoided.durationMs ?? 0;
    costUsd += e.avoided.usage?.costUsd ?? 0;
    tokens +=
      (e.avoided.usage?.inputTokens ?? 0) +
      (e.avoided.usage?.outputTokens ?? 0);
  }
  return { steps, durationMs, costUsd, tokens };
}

function preview(output: string): string {
  let text: string;
  try {
    text = JSON.stringify(JSON.parse(output).value, null, 2) ?? "undefined";
  } catch {
    text = output;
  }
  return text.length > 4000 ? `${text.slice(0, 4000)}\n…` : text;
}

function localHost(host: string | undefined, port: number): boolean {
  return (
    host !== undefined &&
    [`localhost:${port}`, `127.0.0.1:${port}`, `[::1]:${port}`].includes(
      host.toLowerCase(),
    )
  );
}

function send(res: ServerResponse, status: number, body: unknown) {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "cache-control": "no-store",
  });
  res.end(text);
}
