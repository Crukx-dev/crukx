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

- **Anyone with access to the state file.** `.crukx/state.db` stores step outputs in plain
  text. See [Data at rest](#data-at-rest) for what it contains, permissions and encryption.
- **Anyone with access to the Postgres database**, when `PostgresStore` is used: the same data is in the
  `crukx_*` tables.
- **The integrity hash is not a signature.** It detects corruption and accidental edits; a
  party who can write the file can also rewrite the hash.
- **Tenant isolation is an application boundary, not an access control.** Choosing the
  `tenant` value from authenticated identity is the caller's responsibility.
- **Exactly-once external effects.** Not provided; use `s.idempotencyKey` with APIs that
  deduplicate.

## Data at rest

### What the state contains

| Stored | Not stored |
| --- | --- |
| Step **outputs**, in plain text (canonical JSON), with their SHA-256 hash | Step **inputs** (only a hash of them) |
| Workflow names, run ids, versions, step names, tenants | Your source code, environment, credentials |
| **Error messages** of failed steps and runs, which can quote data from an exception | |
| Usage you report (tokens, cost, model), timings, output sizes, events | |
| Results recorded under an `idempotencyKey`, and the key itself | |

Keep secrets and personal data out of step outputs, run ids, step names and error messages, or
encrypt them (below). The same applies to the `crukx_*` tables with `PostgresStore`.

### File permissions

New state is private to its owner: the SDK (TypeScript and Python) creates the `.crukx/`
directory `0700` and `state.db` `0600`, and SQLite creates `state.db-wal` and `state.db-shm`
with the same mode. Existing directories and files keep their permissions; state created by
`0.1.0-preview.0` was `0755`/`0644` (readable by every local user), so tighten it:

```bash
chmod 700 .crukx && chmod 600 .crukx/state.db*
```

- **Windows**: modes do not apply; the folder's ACLs do. Keep `.crukx` inside a folder only
  your account can read.
- **Containers**: mount `.crukx` on a volume owned by the app's user; add `.crukx/` to
  `.dockerignore` so it never ends up in an image.
- **CI**: never upload `.crukx/` as an artifact or cache it across untrusted jobs.
- **Backups and copies** of the file contain the same plain text.

### Deleting data

`retentionDays`, `maxSizeBytes` and deleting a run remove its rows. SQLite may keep the
deleted bytes in free pages until the file is compacted: `maxSizeBytes` compacts after it
deletes; otherwise run `sqlite3 .crukx/state.db VACUUM`. On Postgres, `VACUUM` the `crukx_*`
tables. Deleting a run makes Crukx forget it: rerunning it executes every step again, except
steps with an `idempotencyKey`.

### Encryption at rest

The SDK does not encrypt the state file (`node:sqlite` has no SQLCipher-style encryption).
Options, from simplest:

1. **Disk or volume encryption** (recommended): LUKS/dm-crypt, FileVault, BitLocker, or an
   encrypted cloud volume. Protects a stolen disk or snapshot; not other users or processes on
   a running machine (use permissions for that).
2. **Postgres**: most managed Postgres services encrypt storage at rest; check your
   provider's settings. Connect with TLS and verify the server (`sslmode=verify-full`), and
   give the application a role limited to Crukx's tables:

   ```sql
   -- once, as an admin: the role that runs migrations owns the tables
   CREATE ROLE crukx_app LOGIN PASSWORD '...';
   GRANT SELECT, INSERT, UPDATE, DELETE
     ON crukx_runs, crukx_steps, crukx_events, crukx_idempotency_keys, crukx_schema
     TO crukx_app;
   ```

3. **Encrypt sensitive outputs in your code**, so the state only ever holds ciphertext. The
   integrity hash then covers the ciphertext, and reuse is unaffected (it depends on the input,
   which is only hashed). Keep old keys to decrypt old results. Tested in
   `packages/sdk/tests/encryption-example.test.ts`:

   ```ts
   import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";

   const key = Buffer.from(process.env.CRUKX_OUTPUT_KEY ?? "", "base64"); // 32 bytes, from your KMS

   function seal(value: unknown): string {
     const iv = randomBytes(12);
     const c = createCipheriv("aes-256-gcm", key, iv);
     const data = Buffer.concat([c.update(JSON.stringify(value), "utf8"), c.final()]);
     return Buffer.concat([iv, c.getAuthTag(), data]).toString("base64");
   }

   function unseal<T>(sealed: string): T {
     const b = Buffer.from(sealed, "base64");
     const d = createDecipheriv("aes-256-gcm", key, b.subarray(0, 12));
     d.setAuthTag(b.subarray(12, 28));
     return JSON.parse(Buffer.concat([d.update(b.subarray(28)), d.final()]).toString("utf8"));
   }

   const summary = unseal<string>(
     await ctx.step("summarize", { input: { docId } }, async () => seal(await summarize(doc))),
   );
   ```

## Network surfaces

- **HTTP gateway** (`crukx serve`, `@crukxdev/sdk/gateway`): listens on `127.0.0.1` by
  default; refuses a non-loopback address without `CRUKX_GATEWAY_TOKEN` (bearer token,
  compared in constant time). It sends step results in plain HTTP: put TLS in front of it
  (a reverse proxy) beyond one machine.
- **Local dashboard** (`crukx dashboard`): read-only, `127.0.0.1` only, rejects requests not
  addressed to a local host name (DNS rebinding), strict Content-Security-Policy. It shows step
  results to anyone who can open the port on that machine.

## Checklist

- [ ] `.crukx/` is in `.gitignore` and `.dockerignore` (`crukx init` adds it to both)
- [ ] `.crukx` is `0700` and `state.db*` `0600` (automatic for new state)
- [ ] The disk or volume is encrypted, or sensitive outputs are sealed in code
- [ ] Postgres: TLS with server verification, a role limited to `crukx_*` tables
- [ ] No secrets in step outputs, run ids, step names or error messages
- [ ] `tenant` comes from the authenticated identity, never from request input
- [ ] The gateway has a token and TLS when reachable from other machines
