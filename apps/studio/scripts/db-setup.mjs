// Prepares the Studio database. Idempotent; run it once, and again after an SDK schema change.
//   node scripts/db-setup.mjs            create tables, the restricted role and its rules
//   node scripts/db-setup.mjs --rotate   also give the app role a new password
// Reads the admin URL from .env.admin.local and writes the restricted URL to .env.local.
// Never prints either.
import { randomBytes } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { PostgresStore } from "@crukxdev/sdk";
import { neon } from "@neondatabase/serverless";

const read = (f) => (existsSync(f) ? readFileSync(f, "utf8") : "");
const value = (text, name) =>
  new RegExp(`^${name}="?([^"\\r\\n]+)`, "m").exec(text)?.[1];

const adminUrl =
  process.env.ADMIN_DATABASE_URL ??
  value(read(".env.admin.local"), "ADMIN_DATABASE_URL");
if (!adminUrl) throw new Error("ADMIN_DATABASE_URL is not set");
const sql = neon(adminUrl);
const database = new URL(adminUrl).pathname.slice(1);

await new PostgresStore(sql).migrate();

const local = read(".env.local");
const [role] = await sql`SELECT 1 FROM pg_roles WHERE rolname = 'crukx_app'`;
const needsPassword =
  !role || !value(local, "DATABASE_URL") || process.argv.includes("--rotate");
const password = randomBytes(32).toString("hex");
if (!role) await sql.query("CREATE ROLE crukx_app LOGIN");

const tables = ["crukx_runs", "crukx_steps", "crukx_events"];
const statements = [
  // Nothing is reachable unless granted below. This also covers Neon's Data API roles.
  `REVOKE ALL ON DATABASE "${database}" FROM PUBLIC`,
  `GRANT CONNECT ON DATABASE "${database}" TO crukx_app`,
  "REVOKE ALL ON SCHEMA public FROM PUBLIC",
  "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, crukx_app",
  "GRANT USAGE ON SCHEMA public TO crukx_app",
  "ALTER TABLE crukx_schema ENABLE ROW LEVEL SECURITY",
  // The app can read and write runs, but cannot delete them or change the schema.
  "GRANT SELECT, INSERT, UPDATE ON crukx_runs, crukx_steps TO crukx_app",
  "GRANT SELECT, INSERT ON crukx_events TO crukx_app",
  // Postgres itself keeps visitors apart: without crukx.tenant set, no row is visible.
  ...tables.flatMap((t) => [
    `ALTER TABLE ${t} ENABLE ROW LEVEL SECURITY`,
    `DROP POLICY IF EXISTS crukx_tenant ON ${t}`,
    `CREATE POLICY crukx_tenant ON ${t} TO crukx_app
       USING (tenant = current_setting('crukx.tenant', true))
       WITH CHECK (tenant = current_setting('crukx.tenant', true))`,
  ]),
  // The only two things the app may do across visitors, each as a fixed function.
  "DROP FUNCTION IF EXISTS crukx_studio_steps_today()",
  `CREATE TABLE IF NOT EXISTS crukx_studio_usage (
     day date NOT NULL, kind text NOT NULL, who text NOT NULL, uses integer NOT NULL,
     PRIMARY KEY (day, kind, who))`,
  "ALTER TABLE crukx_studio_usage ENABLE ROW LEVEL SECURITY",
  "REVOKE ALL ON crukx_studio_usage FROM PUBLIC, crukx_app",
  // Each upsert locks its counter row, so simultaneous requests cannot slip past a limit.
  `CREATE OR REPLACE FUNCTION crukx_studio_take(p_kind text, p_who text, p_visitor int, p_everyone int)
     RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
     DECLARE today date := (now() AT TIME ZONE 'utc')::date;
     BEGIN
       INSERT INTO public.crukx_studio_usage AS u VALUES (today, p_kind, p_who, 1)
         ON CONFLICT (day, kind, who) DO UPDATE SET uses = u.uses + 1 WHERE u.uses < p_visitor;
       IF NOT FOUND THEN RETURN 'visitor'; END IF;
       INSERT INTO public.crukx_studio_usage AS u VALUES (today, p_kind, '*', 1)
         ON CONFLICT (day, kind, who) DO UPDATE SET uses = u.uses + 1 WHERE u.uses < p_everyone;
       IF NOT FOUND THEN RETURN 'everyone'; END IF;
       RETURN NULL;
     END $$`,
  `CREATE OR REPLACE FUNCTION crukx_studio_purge() RETURNS void
     LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
       DELETE FROM public.crukx_studio_usage WHERE day < (now() AT TIME ZONE 'utc')::date - 1;
       WITH old AS (
         DELETE FROM public.crukx_runs
         WHERE updated_at < (extract(epoch FROM now()) * 1000)::bigint - 172800000
         RETURNING tenant, workflow, version, run_id),
       steps AS (DELETE FROM public.crukx_steps s USING old o
         WHERE (s.tenant, s.workflow, s.version, s.run_id) = (o.tenant, o.workflow, o.version, o.run_id))
       DELETE FROM public.crukx_events e USING old o
         WHERE (e.tenant, e.workflow, e.version, e.run_id) = (o.tenant, o.workflow, o.version, o.run_id) $$`,
  "REVOKE ALL ON FUNCTION crukx_studio_take(text, text, int, int), crukx_studio_purge() FROM PUBLIC",
  "GRANT EXECUTE ON FUNCTION crukx_studio_take(text, text, int, int), crukx_studio_purge() TO crukx_app",
  // A stuck or leaked connection cannot hold the database.
  "ALTER ROLE crukx_app SET statement_timeout = '10s'",
  "ALTER ROLE crukx_app SET idle_in_transaction_session_timeout = '10s'",
  "ALTER ROLE crukx_app CONNECTION LIMIT 20",
  ...(needsPassword ? [`ALTER ROLE crukx_app PASSWORD '${password}'`] : []),
];
await sql.transaction(statements.map((s) => sql.query(s)));

if (needsPassword) {
  const url = new URL(adminUrl);
  url.username = "crukx_app";
  url.password = password;
  const rest = local
    .split(/\r?\n/)
    .filter((l) => l && !l.startsWith("DATABASE_URL="));
  writeFileSync(
    ".env.local",
    `${[...rest, `DATABASE_URL="${url}"`].join("\n")}\n`,
  );
}
console.log(
  `Database "${database}" ready; crukx_app ${needsPassword ? "has a new password in .env.local" : "unchanged"}.`,
);
