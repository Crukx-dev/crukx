# Roadmap

Plans, not promises: order and scope change with what users need. Ideas and objections are
welcome as issues. What is done is in the [changelog](docs/contracts.md#changelog).

## Now: the next preview (`0.1.0-preview.1`)

- Publish what is on `main` and not yet on npm: idempotency keys, step timeouts, fatal errors,
  retention, `@crukxdev/sdk/pg`, step renames, step sizes, the HTTP gateway, and the CLI's
  `runs`, `steps`, `resume` and `dashboard`.
- Publish the Python client on PyPI.
- A second npm owner and GitHub admin (see CONTRIBUTING.md, "Bus factor").

## Next

- **Retries inside a step**: `retry: { attempts, backoff }`, recorded per attempt.
- **Resuming without a script**: a small worker that picks up failed and interrupted runs.
- **Python**: `async` steps and a decorator API.
- **Gateway clients** for Go and Rust, tested against the gateway in CI.
- **Replay for tests**: run a pipeline's tests against recorded step results.
- **Encryption at rest** for step outputs, built in (today: see SECURITY.md).

## Toward 1.0

1.0 means the API and state format in [docs/stability.md](docs/stability.md) are frozen. We
expect it when: the preview has had real users for at least three months without a change to
the state format; the resilience suite has run on every release since; and at least two
maintainers can review and release (see CONTRIBUTING.md).

## Not planned

- A hosted workflow orchestrator (queues, schedules, triggers). Crukx keeps finished work;
  it runs inside your program, not instead of it.
- Exactly-once external effects without the provider's help. `idempotencyKey` and
  `externalDedup` make it as close as the provider allows.
