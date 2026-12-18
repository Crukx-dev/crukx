# HTTP gateway

Durable steps for any language that speaks HTTP and JSON (Go, Rust, Ruby, shell...), with the
same semantics as the TypeScript SDK. The gateway does not reimplement them: it runs the
engine itself. A client **session** is a `crukx.workflow()` call held open by the gateway; each
step the client starts is a real `ctx.step()`, which completes when the client reports its
result. Hashes, leases, idempotency keys, fatal errors, timeouts and the state database are
exactly those of the SDK, so a run can be started over HTTP and resumed in Node or Python, and
back.

```bash
npx crukx serve                     # http://127.0.0.1:8787, state in ./.crukx/state.db
CRUKX_GATEWAY_TOKEN=... npx crukx serve --host 0.0.0.0 --port 8787 --db /data/state.db
```

Or in a Node program:

```ts
import { createGateway } from "@crukxdev/sdk/gateway";
const gateway = createGateway({ dbPath: "state.db", token: process.env.TOKEN });
await gateway.listen(8787);
```

`createGateway` options: `dbPath`, `store` (e.g. a `PostgresStore`), `tenant`,
`retentionDays`, `maxSizeBytes` (as for `Crukx`), `token`, `sessionTtlMs` (default 60000),
`maxBodyBytes` (default 16 MiB). Every session runs in the gateway's one tenant.

**Security.** With a token, every request except `GET /v1/health` needs
`Authorization: Bearer <token>`. Without one, anyone who can reach the port can run and read
workflows: `crukx serve` refuses to listen on a non-loopback address without
`CRUKX_GATEWAY_TOKEN`. Use TLS (a reverse proxy) across machines.

## Protocol

JSON in, JSON out. Unknown fields are refused (400), so a misspelled option never goes unseen.
JSON has no `undefined`: a `null` option means "not set", except `input`, where `null` is a
value (as in TypeScript, `input: null` and no input hash differently).

| Request | Body | Response |
| --- | --- | --- |
| `POST /v1/sessions` | `{workflow, runId, version?, forkFrom?}` | 201 `{sessionId, workflow, runId, version}` |
| `POST /v1/sessions/:id/steps` | `{name, input?, version?, sideEffect?, idempotencyKey?, externalDedup?, timeoutMs?}` | `{status: "reused", value}` or `{status: "execute", attempt, idempotencyKey}` |
| `POST /v1/sessions/:id/steps/complete` | `{name, value, usage?}` | `{status: "completed", value}` or `{status: "failed", error}` |
| `POST /v1/sessions/:id/steps/fail` | `{name, error, fatal?, usage?}` | `{status: "failed", error}` |
| `POST /v1/sessions/:id/complete` | `{result?}` | `{status: "completed", result}` |
| `POST /v1/sessions/:id/fail` | `{error}` | `{status: "failed", error}` |
| `POST /v1/sessions/:id/heartbeat` | `{}` | `{ok: true}` |
| `POST /v1/sessions/:id/abandon` | `{}` | `{status: "abandoned"}` |
| `GET /v1/runs/:workflow/:runId?version=` | | `{run, steps, events}` as `crukx.getRun` |
| `GET /v1/health` | | `{ok: true}` |

Step options mean what they mean in the SDK (see the README). For each step:

1. `POST .../steps`. `"reused"`: use `value`, do not execute. `"execute"`: run the step,
   passing `idempotencyKey` to APIs that deduplicate by it (it is the SDK's `s.idempotencyKey`).
2. Report the outcome: `steps/complete` with the value, or `steps/fail` with a message
   (`fatal: true` for a poison pill: resume then refuses the step until its `input` or
   `version` changes). `usage` is `{inputTokens?, outputTokens?, costUsd?, model?, provider?}`.
   The response's `value` is the stored value; use it rather than your own copy.

Steps of one session may execute in parallel. Finish the session with `complete` or `fail`
once no step is executing (else 409 `STEPS_IN_FLIGHT`).

**Errors** are `{"error": {"code", "message"}}`: 400 (`BAD_REQUEST`, `INVALID_ARGUMENT`,
`NON_SERIALIZABLE`), 401 `UNAUTHORIZED`, 404 `NOT_FOUND` (also a finished or abandoned
session), 413 `PAYLOAD_TOO_LARGE`, 409 for every engine refusal, by its SDK code
(`RUN_IN_PROGRESS`, `SIDE_EFFECT_UNCERTAIN`, `FATAL_STEP`, `DUPLICATE_STEP`,
`IDEMPOTENCY_CONFLICT`, `IDEMPOTENCY_KEY_IN_USE`, `INTEGRITY`, `STEP_NOT_RUNNING`,
`STEPS_IN_FLIGHT`), 500 `INTERNAL`. A step error that ends a step is a 200 with
`status: "failed"`: e.g. a step that passed its `timeoutMs` before the client reported is
`STEP_TIMEOUT`, whatever the client reports.

## Crashes

A session with no request for `sessionTtlMs` is **abandoned**, exactly as if its process had
crashed: steps still executing stay `running` and the run is released at once. On resume a
plain step executes again, and a `"reuse-result"` step raises `SIDE_EFFECT_UNCERTAIN` (or,
with `externalDedup`, executes again with the same idempotency key): an effect that may have
happened is never silently repeated. While a step runs longer than `sessionTtlMs / 3`, send
`heartbeat`. `abandon` does the same at once (a client shutting down). If the gateway itself
dies, its lease is taken over as any crashed process's; `crukx serve` abandons open sessions
on SIGINT/SIGTERM.

Large integers: values pass through JSON numbers, exact only within ±(2^53−1). Send larger
IDs as strings.

## Example (curl)

```bash
G=http://127.0.0.1:8787/v1
S=$(curl -s -XPOST $G/sessions -d '{"workflow":"report","runId":"r1"}' | jq -r .sessionId)
curl -s -XPOST $G/sessions/$S/steps -d '{"name":"fetch","input":{"url":"https://example.com"}}'
# {"status":"execute","attempt":1,"idempotencyKey":"..."}: do the work, then
curl -s -XPOST $G/sessions/$S/steps/complete -d '{"name":"fetch","value":{"bytes":1256}}'
curl -s -XPOST $G/sessions/$S/complete -d '{"result":"done"}'
```

Run it again with the same `runId`: `fetch` answers `{"status":"reused",...}`.
