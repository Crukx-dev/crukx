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
  functions: count a use against the daily limits, and delete runs untouched for 48 hours.
- Queries use Neon's HTTP driver, so no connections are held open.
- A visitor is a random HTTP-only cookie. Only its hash is stored.
- Visitors pick from fixed premises and endings; no visitor text reaches the model or the database.

`pnpm test` checks these rules against the real database when `.env.local` has a `DATABASE_URL`.

## Limits

- Each network address gets 40 model calls a day (`STUDIO_VISITOR_CALLS`) and everyone together 400
  (`STUDIO_DAILY_CALLS`). Reusing a saved step is free. Days are UTC. People behind one shared
  address share its limit.
- The limit relies on `x-real-ip`, which Vercel sets. On another host, make the proxy set it and
  drop any value sent by the visitor.
- Limits need `DATABASE_URL`; the local SQLite mode has none.
- Old runs are deleted when someone next uses the demo, not on a timer.
- On Postgres, a run whose server died resumes after its 30-second lease expires.
