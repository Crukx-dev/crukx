# Security

## Reporting a vulnerability

Report privately through GitHub: **Security → Report a vulnerability** on
[Crukx-dev/crukx](https://github.com/Crukx-dev/crukx/security). Do not open a public issue.

Include affected version, reproduction steps and impact. We acknowledge within 2 business days.

## Supported versions

Developer preview: only the latest `0.x` release receives fixes. After 1.0, the previous major
version also receives security fixes for six months ([stability promise](docs/stability.md)).

## Security model of `@crukxdev/sdk`

What the SDK protects:

- **Tenant isolation.** The `tenant` option is part of every run and step key; one tenant
  cannot read or reuse another tenant's results through the SDK.
- **Integrity.** Every stored step output carries a SHA-256 hash, verified before reuse.
  A mismatch raises `IntegrityError`; corrupted data is never returned.
- **No false success.** A step is marked completed in the same transaction that stores its output.
- **Fenced writes.** An execution that lost its run lease cannot record results.
- **Side effects.** Never replayed implicitly; interrupted side effects raise
  `SideEffectUncertainError`.

What it does not protect against:

- **Anyone with access to the state file.** `.crukx/state.db` stores step inputs' hashes and
  step outputs in plain text. Treat it like your application database: keep it out of version
  control (`crukx init` adds it to `.gitignore`), restrict file permissions, and do not store
  secrets as step outputs.
- **Anyone with access to the Postgres database**, when `PostgresStore` is used: the same data is in the
  `crukx_*` tables.
- **The integrity hash is not a signature.** It detects corruption and accidental edits; a
  party who can write the file can also rewrite the hash.
- **Tenant isolation is an application boundary, not an access control.** Choosing the
  `tenant` value from authenticated identity is the caller's responsibility.
- **Exactly-once external effects.** Not provided; use `s.idempotencyKey` with APIs that
  deduplicate.
