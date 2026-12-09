# Crukx Studio

A four-call story workflow you can interrupt, resume and branch to another ending. Every time, token
and cost shown comes from a real run.

## Run it

```bash
pnpm install && pnpm --filter @crukxdev/sdk build
cd apps/studio
cp .env.example .env.local   # set AI_GATEWAY_API_KEY
pnpm dev
```

Without `DATABASE_URL`, runs are saved in a local SQLite file.

## Postgres

Use a database that holds nothing else. Put its owner URL in `.env.admin.local` as
`ADMIN_DATABASE_URL`, which Next.js never loads, then:

```bash
pnpm db:setup              # add --rotate to change the app's password
```

This creates the tables and `crukx_app`, the only login the app uses, and writes its URL to
`.env.local`. Deploy with that URL only, never the owner's.

- Row-level security shows each request only its own visitor's rows, and none if no visitor is set.
- `crukx_app` cannot delete rows, change the schema or read other schemas. It can call two fixed
  functions: count the last day's model calls, and delete runs untouched for 48 hours.
- Queries use Neon's HTTP driver, so no connections are held open.
- A visitor is a random HTTP-only cookie. Only its hash is stored.
- Visitors pick from fixed premises and endings; no visitor text reaches the model or the database.

`pnpm test` checks these rules against the real database when `.env.local` has a `DATABASE_URL`.

## Limits

- `STUDIO_DAILY_STEPS` (default 400) caps model calls per day for everyone together. Add a per-IP
  rate limit at the edge before sharing the demo widely: one person can use up the daily allowance.
- Old runs are deleted when someone next uses the demo, not on a timer.
- On Postgres, a run whose server died resumes after its 30-second lease expires.
