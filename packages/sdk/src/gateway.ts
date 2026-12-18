/**
 * HTTP gateway: durable steps for any language that speaks HTTP + JSON (Go, Rust, Ruby...).
 *
 * The gateway runs the real engine. A client session is a `crukx.workflow()` call held open
 * by the gateway; each step the client starts is a real `ctx.step()` whose fn settles when
 * the client reports the result. Checkpointing, hashes, leases, idempotency keys, fatal
 * errors and timeouts are therefore exactly those of the TypeScript SDK, not a
 * reimplementation. Protocol: docs/gateway.md.
 *
 * A session that stops calling (client crashed, network gone) expires after `sessionTtlMs`
 * and is treated as a crashed process: its in-flight steps are left "running", so a
 * "reuse-result" effect raises SideEffectUncertainError on resume instead of repeating, and
 * the run is released at once for the next session to resume.
 */
import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import {
  type IncomingMessage,
  type Server,
  type ServerResponse,
  createServer,
} from "node:http";
import type { AddressInfo } from "node:net";
import {
  Crukx,
  type StepContext,
  type StepOptions,
  type WorkflowContext,
} from "./crukx.js";
import {
  CrukxError,
  FatalStepError,
  InvalidArgumentError,
  LeaseLostError,
} from "./errors.js";
import { SqliteStore, type Store, type Usage } from "./store.js";

export interface GatewayOptions {
  /** SQLite file. Default: $CRUKX_DB or ./.crukx/state.db. */
  dbPath?: string;
  /** Storage adapter (e.g. PostgresStore); overrides dbPath. Not closed by `close()`. */
  store?: Store;
  /** Every session of this gateway runs in this tenant. Default "default". */
  tenant?: string;
  /** As CrukxOptions. */
  retentionDays?: number;
  /** As CrukxOptions. */
  maxSizeBytes?: number;
  /**
   * Required as `Authorization: Bearer <token>` on every request except GET /v1/health.
   * Without it, anyone who can reach the port can run and read workflows.
   */
  token?: string;
  /** A session with no request for this long is abandoned (as a crash). Default 60000. */
  sessionTtlMs?: number;
  /** Largest request body accepted. Default 16 MiB. */
  maxBodyBytes?: number;
}

export interface Gateway {
  /** The node:http server; `listen` and `close` are the usual way to drive it. */
  readonly server: Server;
  /** Start listening. Host defaults to 127.0.0.1; port 0 picks a free port. */
  listen(port?: number, host?: string): Promise<AddressInfo>;
  /** Abandon every open session (as a crash), stop listening, close the store it opened. */
  close(): Promise<void>;
}

type Outcome<T> = { ok: true; value: T } | { ok: false; error: unknown };

interface Deferred<T> {
  promise: Promise<T>;
  resolve(v: T): void;
  reject(e: unknown): void;
}

interface RemoteStep {
  s: StepContext;
  result: Deferred<unknown>;
  settled: Promise<Outcome<unknown>>;
}

interface Session {
  id: string;
  workflow: string;
  runId: string;
  version: string;
  ctx: WorkflowContext;
  finish: Deferred<unknown>;
  outcome: Promise<Outcome<unknown>>;
  steps: Map<string, RemoteStep>;
  /** Set when abandoned: the session's store then refuses step writes and lease renewal. */
  dead: boolean;
  timer: NodeJS.Timeout | undefined;
}

/** Thrown into a session's pending work when it is abandoned. */
export class SessionExpiredError extends CrukxError {
  constructor(id: string) {
    super("SESSION_EXPIRED", `gateway session ${id} was abandoned`);
  }
}

class HttpError extends CrukxError {
  constructor(
    readonly status: number,
    code: string,
    message: string,
  ) {
    super(code, message);
  }
}

/** Store writes that only the lease holder may make; refused once a session is abandoned. */
const STEP_WRITES = new Set<string | symbol>([
  "startStep",
  "completeStep",
  "failStep",
  "copyStep",
  "claimIdempotencyKey",
]);

const STEP_FIELDS = new Set([
  "name",
  "input",
  "version",
  "sideEffect",
  "idempotencyKey",
  "externalDedup",
  "timeoutMs",
]);

export function createGateway(options: GatewayOptions = {}): Gateway {
  const ownsStore = options.store === undefined;
  const store =
    options.store ??
    new SqliteStore(
      options.dbPath ?? process.env.CRUKX_DB ?? ".crukx/state.db",
    );
  const crukxOptions = {
    tenant: options.tenant,
    retentionDays: options.retentionDays,
    maxSizeBytes: options.maxSizeBytes,
  };
  // Validates the options once, and serves run reports.
  const reader = new Crukx({ ...crukxOptions, store: unclosable(store) });
  const ttlMs = options.sessionTtlMs ?? 60_000;
  if (!(Number.isInteger(ttlMs) && ttlMs > 0 && ttlMs <= 2 ** 31 - 1))
    throw new InvalidArgumentError("sessionTtlMs must be a positive integer");
  const maxBody = options.maxBodyBytes ?? 16 * 1024 * 1024;
  const token = options.token === undefined ? undefined : digest(options.token);
  const sessions = new Map<string, Session>();

  function touch(session: Session) {
    clearTimeout(session.timer);
    session.timer = setTimeout(() => abandon(session), ttlMs);
    session.timer.unref();
  }

  /** Crash semantics: pending steps stay "running", the run is failed and released. */
  function abandon(session: Session): Promise<Outcome<unknown>> {
    if (!session.dead) {
      session.dead = true;
      clearTimeout(session.timer);
      const e = new SessionExpiredError(session.id);
      for (const step of session.steps.values()) step.result.reject(e);
      session.finish.reject(e);
    }
    sessions.delete(session.id);
    return session.outcome;
  }

  async function start(body: Record<string, unknown>) {
    only(body, new Set(["workflow", "runId", "version", "forkFrom"]));
    if (
      optional(body.version) !== undefined &&
      typeof body.version !== "string"
    )
      throw invalid("version must be a string");
    const session = {
      id: randomUUID(),
      finish: deferred<unknown>(),
      steps: new Map(),
      dead: false,
      timer: undefined,
    } as unknown as Session;
    const crukx = new Crukx({
      ...crukxOptions,
      store: fenced(store, () => session.dead),
    });
    const started = deferred<WorkflowContext>();
    session.outcome = settle(
      crukx.workflow(
        body.workflow as string,
        {
          runId: body.runId as string,
          version: optional(body.version),
          forkFrom: optional(body.forkFrom),
        },
        (ctx) => {
          started.resolve(ctx);
          return session.finish.promise;
        },
      ),
    );
    const first = await Promise.race([
      started.promise,
      session.outcome.then((o) => o),
    ]);
    if ("ok" in first) throw (first as { error: unknown }).error;
    session.ctx = first;
    session.workflow = first.workflow;
    session.runId = first.runId;
    session.version = first.version;
    sessions.set(session.id, session);
    touch(session);
    return {
      sessionId: session.id,
      workflow: session.workflow,
      runId: session.runId,
      version: session.version,
    };
  }

  async function step(session: Session, body: Record<string, unknown>) {
    only(body, STEP_FIELDS);
    const name = body.name as string;
    // JSON has no undefined: null means "not set", except for input, where null is a value.
    const opts: StepOptions = {
      version: optional(body.version),
      sideEffect: optional(body.sideEffect),
      idempotencyKey: optional(body.idempotencyKey),
      externalDedup: optional(body.externalDedup),
      timeoutMs: optional(body.timeoutMs),
    };
    if ("input" in body) opts.input = body.input;
    const result = deferred<unknown>();
    const called = deferred<StepContext>();
    const settled = settle(
      session.ctx.step(name, opts, (s) => {
        called.resolve(s);
        return result.promise;
      }),
    );
    // fn is called before the step can settle, so whichever comes first tells the story:
    // settled first means the recorded result was reused (or the step was refused).
    const first = await Promise.race([called.promise, settled]);
    if ("ok" in first) {
      const o = first as Outcome<unknown>;
      if (!o.ok) throw o.error;
      return { status: "reused", value: o.value ?? null };
    }
    session.steps.set(name, { s: first, result, settled });
    return {
      status: "execute",
      attempt: first.attempt,
      idempotencyKey: first.idempotencyKey,
    };
  }

  async function finishStep(
    session: Session,
    body: Record<string, unknown>,
    ok: boolean,
  ) {
    only(
      body,
      new Set(
        ok ? ["name", "value", "usage"] : ["name", "error", "fatal", "usage"],
      ),
    );
    const name = body.name as string;
    const running = session.steps.get(name);
    if (!running)
      throw new HttpError(
        409,
        "STEP_NOT_RUNNING",
        `step "${name}" is not executing in this session`,
      );
    if (body.usage !== undefined && body.usage !== null) {
      if (typeof body.usage !== "object" || Array.isArray(body.usage))
        throw invalid("usage must be an object");
      running.s.reportUsage(body.usage as Usage);
    }
    if (ok) running.result.resolve(body.value);
    else {
      if (typeof body.error !== "string" || body.error === "")
        throw invalid("error must be a non-empty string");
      if (body.fatal !== undefined && typeof body.fatal !== "boolean")
        throw invalid("fatal must be a boolean");
      running.result.reject(
        body.fatal ? new FatalStepError(name, body.error) : remote(body.error),
      );
    }
    const o = await running.settled;
    session.steps.delete(name);
    // A step that timed out before the client reported is failed whatever it reports.
    return o.ok
      ? { status: "completed", value: o.value ?? null }
      : { status: "failed", error: errorBody(o.error) };
  }

  async function finish(
    session: Session,
    body: Record<string, unknown>,
    ok: boolean,
  ) {
    only(body, new Set(ok ? ["result"] : ["error"]));
    if (session.steps.size > 0)
      throw new HttpError(
        409,
        "STEPS_IN_FLIGHT",
        `steps still executing: ${[...session.steps.keys()].join(", ")}`,
      );
    if (ok) session.finish.resolve(body.result ?? null);
    else {
      if (typeof body.error !== "string" || body.error === "")
        throw invalid("error must be a non-empty string");
      session.finish.reject(remote(body.error));
    }
    clearTimeout(session.timer);
    sessions.delete(session.id);
    const o = await session.outcome;
    return o.ok
      ? { status: "completed", result: o.value ?? null }
      : { status: "failed", error: errorBody(o.error) };
  }

  async function route(req: IncomingMessage): Promise<[number, unknown]> {
    const url = new URL(req.url ?? "/", "http://gateway");
    const parts = url.pathname.split("/").filter(Boolean);
    if (parts[0] !== "v1") throw notFound();
    const [, resource, id, action, sub] = parts;
    if (req.method === "GET" && resource === "health" && !id)
      return [200, { ok: true }];
    if (token && !authorized(req.headers.authorization, token))
      throw new HttpError(401, "UNAUTHORIZED", "missing or wrong bearer token");

    if (req.method === "GET" && resource === "runs" && id && action && !sub) {
      const report = await reader.getRun(
        decodeURIComponent(id),
        decodeURIComponent(action),
        url.searchParams.get("version") ?? "0",
      );
      if (!report) throw notFound("no such run");
      return [200, report];
    }
    if (req.method !== "POST" || resource !== "sessions") throw notFound();
    const body = await readJson(req, maxBody);
    if (!id) return [201, await start(body)];

    const session = sessions.get(id);
    if (!session)
      throw notFound(`no open session ${id} (finished, or abandoned)`);
    touch(session);
    const path = [action, sub].filter(Boolean).join("/");
    switch (path) {
      case "heartbeat":
        only(body, new Set());
        return [200, { ok: true }];
      case "steps":
        return [200, await step(session, body)];
      case "steps/complete":
        return [200, await finishStep(session, body, true)];
      case "steps/fail":
        return [200, await finishStep(session, body, false)];
      case "complete":
        return [200, await finish(session, body, true)];
      case "fail":
        return [200, await finish(session, body, false)];
      case "abandon":
        only(body, new Set());
        await abandon(session);
        return [200, { status: "abandoned" }];
    }
    throw notFound();
  }

  const server = createServer((req, res) => {
    route(req).then(
      ([status, body]) => send(res, status, body),
      (e) => send(res, httpStatus(e), { error: errorBody(e) }),
    );
  });

  return {
    server,
    listen(port = 0, host = "127.0.0.1") {
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, host, () => {
          server.off("error", reject);
          resolve(server.address() as AddressInfo);
        });
      });
    },
    async close() {
      await Promise.all([...sessions.values()].map(abandon));
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      });
      if (ownsStore) store.close();
    },
  };
}

/**
 * The shared store, as one session sees it: step writes and renewals stop once it is dead.
 * When a session is abandoned its run is usually failed (lease released) before its in-flight
 * steps' failStep, which the store then refuses as not the lease holder; this keeps them
 * "running" whatever the order.
 */
function fenced(store: Store, dead: () => boolean): Store {
  return new Proxy(store, {
    get(target, prop) {
      const value = Reflect.get(target, prop, target);
      if (typeof value !== "function") return value;
      if (prop === "close") return () => {};
      if (prop === "renewLease")
        return (...args: unknown[]) =>
          dead() ? Promise.resolve(false) : value.apply(target, args);
      if (STEP_WRITES.has(prop))
        return (...args: unknown[]) =>
          dead()
            ? Promise.reject(
                new LeaseLostError((args[0] as { runId: string }).runId),
              )
            : value.apply(target, args);
      return value.bind(target);
    },
  });
}

function unclosable(store: Store): Store {
  return fenced(store, () => false);
}

function deferred<T>(): Deferred<T> {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  // Rejections are always observed through the step or workflow they belong to.
  promise.catch(() => {});
  return { promise, resolve, reject };
}

function settle<T>(p: Promise<T>): Promise<Outcome<T>> {
  return p.then(
    (value) => ({ ok: true, value }),
    (error) => ({ ok: false, error }),
  );
}

/** An error the client reported, recorded as `RemoteError: <message>`. */
function remote(message: string): Error {
  const e = new Error(message);
  e.name = "RemoteError";
  return e;
}

/** The engine validates the value; T comes from where it is passed. */
function optional<T>(v: unknown): T | undefined {
  return v === null ? undefined : (v as T | undefined);
}

function only(body: Record<string, unknown>, allowed: Set<string>) {
  for (const k of Object.keys(body))
    if (!allowed.has(k)) throw invalid(`unknown field "${k}"`);
}

function invalid(message: string) {
  return new HttpError(400, "BAD_REQUEST", message);
}

function notFound(message = "no such endpoint") {
  return new HttpError(404, "NOT_FOUND", message);
}

function digest(s: string): Buffer {
  return createHash("sha256").update(s).digest();
}

function authorized(header: string | undefined, token: Buffer): boolean {
  const m = /^Bearer (.+)$/.exec(header ?? "");
  return m !== null && timingSafeEqual(digest(m[1] as string), token);
}

async function readJson(
  req: IncomingMessage,
  max: number,
): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > max)
      throw new HttpError(413, "PAYLOAD_TOO_LARGE", `body over ${max} bytes`);
    chunks.push(chunk as Buffer);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  if (text.trim() === "") return {};
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    throw invalid("body is not valid JSON");
  }
  if (typeof body !== "object" || body === null || Array.isArray(body))
    throw invalid("body must be a JSON object");
  return body as Record<string, unknown>;
}

function errorBody(e: unknown): { code: string; message: string } {
  if (e instanceof CrukxError) return { code: e.code, message: e.message };
  return {
    code: "INTERNAL",
    message: e instanceof Error ? `${e.name}: ${e.message}` : String(e),
  };
}

function httpStatus(e: unknown): number {
  if (e instanceof HttpError) return e.status;
  if (!(e instanceof CrukxError)) return 500;
  return e.code === "INVALID_ARGUMENT" || e.code === "NON_SERIALIZABLE"
    ? 400
    : 409;
}

function send(res: ServerResponse, status: number, body: unknown) {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(text),
  });
  res.end(text);
}
