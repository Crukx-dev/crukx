/**
 * The local dashboard's single page. Self-contained (no CDN, works offline). Every value from
 * the state file is inserted as text, never as HTML.
 */
export const PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crukx runs</title>
<style>
:root{--bg:#fff;--soft:#f7f8fa;--ink:#030712;--text:#364153;--muted:#6a7282;--hair:#e8e9ec;
  --accent:#086fdc;--wash:#e8f2fe;--ok:#11845b;--okw:#e5f5ee;--bad:#c2410c;--badw:#fdeee6;
  --warn:#a16207;--warnw:#fdf6dc;--bar:#086fdc;--size:#7c5cd6;
  --mono:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;color-scheme:light}
@media (prefers-color-scheme:dark){:root{--bg:#0b0f17;--soft:#121826;--ink:#f3f4f6;--text:#cbd2dc;
  --muted:#8b95a5;--hair:#232b3a;--accent:#6aaeff;--wash:#14263f;--ok:#4cc38a;--okw:#10291f;
  --bad:#fb8a5a;--badw:#2d1a12;--warn:#e3b341;--warnw:#2a2310;--bar:#5b9dff;--size:#a58cf0;color-scheme:dark}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 Inter,system-ui,-apple-system,"Segoe UI",sans-serif}
header{display:flex;flex-wrap:wrap;gap:12px 24px;align-items:baseline;justify-content:space-between;padding:20px 24px 16px;border-bottom:1px solid var(--hair)}
h1{margin:0;font-size:18px;color:var(--ink);letter-spacing:-.02em}
h1 span{color:var(--accent)}
.meta{color:var(--muted);font-size:12px;font-family:var(--mono);overflow-wrap:anywhere}
main{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.15fr);min-height:calc(100vh - 64px);align-items:start}
#runs-pane{align-self:stretch}
section{min-width:0;padding:20px 24px}
#runs-pane{border-right:1px solid var(--hair)}
.tiles{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin-bottom:16px}
.tile{background:var(--soft);border-radius:10px;padding:10px 12px}
.tile b{display:block;color:var(--ink);font-size:18px;font-variant-numeric:tabular-nums}
.tile small{color:var(--muted);font-size:12px}
.filters{display:flex;gap:8px;margin-bottom:12px}
select,input{font:inherit;color:var(--ink);background:var(--bg);border:1px solid var(--hair);border-radius:8px;padding:6px 10px;min-width:0}
input{flex:1}
table{width:100%;border-collapse:collapse}
th{text-align:left;font-size:11px;font-weight:600;letter-spacing:.06em;text-transform:uppercase;color:var(--muted);padding:6px 8px;border-bottom:1px solid var(--hair)}
td{padding:8px;border-bottom:1px solid var(--hair);vertical-align:top;font-variant-numeric:tabular-nums}
#runs tbody tr{cursor:pointer}
#runs tbody tr:hover,#runs tbody tr[aria-selected=true]{background:var(--wash)}
.id{color:var(--ink);font-weight:600;overflow-wrap:anywhere}
.sub{color:var(--muted);font-size:12px}
.err{color:var(--bad);font-size:12px;overflow-wrap:anywhere}
.pill{display:inline-block;padding:1px 8px;border-radius:99px;font-size:12px;font-weight:600;white-space:nowrap}
.completed,.reuse{background:var(--okw);color:var(--ok)}
.failed,.refused,.fatal{background:var(--badw);color:var(--bad)}
.running,.uncertain{background:var(--warnw);color:var(--warn)}
.again{background:var(--wash);color:var(--accent)}
.bar{height:6px;border-radius:3px;background:var(--hair);margin-top:4px;min-width:60px}
.bar i{display:block;height:100%;border-radius:3px;background:var(--bar)}
.bar.size i{background:var(--size)}
.empty{color:var(--muted);padding:32px 0;text-align:center}
h2{margin:0 0 4px;font-size:16px;color:var(--ink);overflow-wrap:anywhere}
details{margin-top:6px}
summary{cursor:pointer;color:var(--accent);font-size:12px}
pre{margin:6px 0 0;padding:10px;background:var(--soft);border-radius:8px;max-height:260px;overflow:auto;font:12px/1.5 var(--mono);white-space:pre-wrap;overflow-wrap:anywhere}
.why{color:var(--muted);font-size:12px;margin-top:2px}
.note{color:var(--muted);font-size:12px;margin-top:14px}
@media (max-width:900px){main{grid-template-columns:minmax(0,1fr);min-height:0}#runs-pane{border-right:0;border-bottom:1px solid var(--hair)}
  section{padding:16px}header{padding:16px}.tiles{grid-template-columns:repeat(2,minmax(0,1fr))}.hide-sm{display:none}}
</style>
</head>
<body>
<header>
  <h1>crukx <span>runs</span></h1>
  <div class="meta" id="meta">loading…</div>
</header>
<main>
  <section id="runs-pane">
    <div class="tiles" id="tiles"></div>
    <div class="filters">
      <select id="status" aria-label="Status">
        <option value="">All statuses</option><option>running</option><option>failed</option><option>completed</option>
      </select>
      <input id="workflow" placeholder="Workflow" aria-label="Workflow">
    </div>
    <table id="runs"><thead><tr><th>Status</th><th>Run</th><th>Steps</th><th class="hide-sm">Time</th><th>Updated</th></tr></thead><tbody></tbody></table>
  </section>
  <section id="detail"><p class="empty">Select a run to see its steps.</p></section>
</main>
<script>
"use strict";
const $ = (s) => document.querySelector(s);
function el(tag, props, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (k === "class") n.className = v;
    else if (k === "style") n.setAttribute("style", v);
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v);
  }
  for (const kid of kids.flat()) if (kid !== null && kid !== undefined && kid !== false)
    n.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  return n;
}
function dur(ms) {
  if (ms === null || ms === undefined) return "";
  if (ms < 1000) return Math.round(ms) + "ms";
  if (ms < 60000) return (ms / 1000).toFixed(1) + "s";
  const m = Math.floor(ms / 60000);
  return m < 60 ? m + "m" + Math.round((ms % 60000) / 1000) + "s" : Math.floor(m / 60) + "h" + (m % 60) + "m";
}
function size(n) {
  if (n === null || n === undefined) return "";
  return n < 1024 ? n + " B" : n < 1048576 ? (n / 1024).toFixed(1) + " KB" : (n / 1048576).toFixed(1) + " MB";
}
function ago(t) {
  const s = Math.max(0, (Date.now() - t) / 1000);
  return s < 60 ? "just now" : s < 3600 ? Math.floor(s / 60) + "m ago" : s < 86400 ? Math.floor(s / 3600) + "h ago" : Math.floor(s / 86400) + "d ago";
}
const money = (v) => "$" + (v < 1 ? v.toFixed(4) : v.toFixed(2));
const pill = (text, cls) => el("span", { class: "pill " + (cls || text) }, text);
const bar = (part, whole, cls) => el("div", { class: "bar " + (cls || "") }, el("i", { style: "width:" + (whole > 0 ? Math.max(2, (100 * part) / whole) : 0) + "%" }));
const key = (r) => [r.workflow, r.runId, r.version].join("\\u0000");
let selected = location.hash.slice(1) ? decodeURIComponent(location.hash.slice(1)) : null;

async function get(path) {
  const r = await fetch(path, { cache: "no-store" });
  if (!r.ok) throw new Error((await r.json()).error || r.statusText);
  return r.json();
}

async function loadRuns() {
  const q = new URLSearchParams();
  if ($("#status").value) q.set("status", $("#status").value);
  if ($("#workflow").value.trim()) q.set("workflow", $("#workflow").value.trim());
  const data = await get("/api/runs?" + q);
  $("#meta").textContent = data.dbPath + " · tenant " + data.tenant;
  const runs = data.runs;
  const t = runs.reduce((a, r) => ({ failed: a.failed + (r.status === "failed"), ms: a.ms + r.saved.durationMs, cost: a.cost + r.saved.costUsd, reused: a.reused + r.saved.steps }), { failed: 0, ms: 0, cost: 0, reused: 0 });
  $("#tiles").replaceChildren(
    el("div", { class: "tile" }, el("b", {}, runs.length), el("small", {}, "runs shown")),
    el("div", { class: "tile" }, el("b", {}, t.failed), el("small", {}, "failed")),
    el("div", { class: "tile" }, el("b", {}, t.reused), el("small", {}, "steps reused")),
    el("div", { class: "tile", title: "Time and provider-reported cost the original executions took" }, el("b", {}, dur(t.ms) || "0ms"), el("small", {}, "not repeated" + (t.cost ? " · " + money(t.cost) : ""))),
  );
  const body = $("#runs tbody");
  if (runs.length === 0) {
    body.replaceChildren(el("tr", {}, el("td", { colspan: "5", class: "empty" }, "No runs yet. Run a workflow and they appear here.")));
    return;
  }
  body.replaceChildren(...runs.map((r) => {
    const s = r.steps;
    return el("tr", { "aria-selected": String(key(r) === selected), onclick: () => select(r) },
      el("td", {}, pill(r.status)),
      el("td", {}, el("div", { class: "id" }, r.runId), el("div", { class: "sub" }, r.workflow + (r.version !== "0" ? " · v" + r.version : "")), r.error ? el("div", { class: "err" }, r.error.split("\\n")[0].slice(0, 140)) : null),
      el("td", {}, s.completed + "/" + s.total, s.failed ? el("div", { class: "sub" }, s.failed + " failed") : null),
      el("td", { class: "hide-sm" }, dur(s.durationMs)),
      el("td", { class: "sub" }, ago(r.updatedAt)),
    );
  }));
}

function select(r) {
  selected = key(r);
  history.replaceState(null, "", "#" + encodeURIComponent(selected));
  for (const tr of document.querySelectorAll("#runs tbody tr")) tr.setAttribute("aria-selected", "false");
  loadRuns();
  loadDetail();
}

const ACTION = { reuse: "reuse", "run again": "again", refused: "refused", uncertain: "uncertain" };

async function loadDetail() {
  if (!selected) return;
  const [workflow, runId, version] = selected.split("\\u0000");
  let d;
  try {
    d = await get("/api/runs/" + encodeURIComponent(workflow) + "/" + encodeURIComponent(runId) + "?version=" + encodeURIComponent(version));
  } catch (e) {
    $("#detail").replaceChildren(el("p", { class: "empty" }, String(e.message)));
    return;
  }
  const open = new Set([...document.querySelectorAll("#detail details[open]")].map((n) => n.dataset.step));
  const steps = d.steps;
  const maxMs = Math.max(0, ...steps.map((s) => s.durationMs || 0));
  const maxB = Math.max(0, ...steps.map((s) => s.outputBytes || 0));
  $("#detail").replaceChildren(...[
    el("h2", {}, d.run.workflow + " / " + d.run.runId),
    el("div", { class: "sub" }, "version " + d.run.version + " · ", pill(d.run.status), " · started " + ago(d.run.createdAt)),
    d.run.error ? el("pre", {}, d.run.error) : null,
    d.saved.steps ? el("p", { class: "sub" }, "Reuse avoided " + dur(d.saved.durationMs) + (d.saved.tokens ? ", " + d.saved.tokens + " tokens" : "") + (d.saved.costUsd ? ", " + money(d.saved.costUsd) : "") + " across " + d.saved.steps + " reused step" + (d.saved.steps === 1 ? "" : "s") + ".") : null,
    steps.length === 0 ? el("p", { class: "empty" }, "No steps recorded.") :
    el("table", {},
      el("thead", {}, el("tr", {}, el("th", {}, "Step"), el("th", {}, "Time"), el("th", {}, "Output"), el("th", { class: "hide-sm" }, "Usage"), el("th", {}, "On rerun"))),
      el("tbody", {}, ...steps.map((s) => el("tr", {},
        el("td", {},
          el("div", { class: "id" }, s.name), el("div", { class: "sub" }, s.fatal ? "fatal" : s.status, s.attempts > 1 ? " · " + s.attempts + " tries" : "", s.sideEffect ? " · " + s.sideEffect : ""),
          s.error ? el("div", { class: "err" }, s.error.split("\\n")[0].slice(0, 200)) : null,
          s.preview !== null ? (() => { const n = el("details", { "data-step": s.name }, el("summary", {}, "result"), el("pre", {}, s.preview)); if (open.has(s.name)) n.open = true; return n; })() : null),
        el("td", {}, dur(s.durationMs), s.durationMs !== null ? bar(s.durationMs, maxMs) : null),
        el("td", {}, size(s.outputBytes), s.outputBytes !== null ? bar(s.outputBytes, maxB, "size") : null),
        el("td", { class: "hide-sm sub" }, s.usage ? [(s.usage.inputTokens || s.usage.outputTokens) ? (s.usage.inputTokens || 0) + "+" + (s.usage.outputTokens || 0) + " tok" : "", s.usage.costUsd !== undefined ? " " + money(s.usage.costUsd) : "", s.usage.model ? el("div", {}, s.usage.model) : null] : ""),
        el("td", {}, pill(s.plan.action, ACTION[s.plan.action]), el("div", { class: "why" }, s.plan.why)),
      ))),
    ),
    el("p", { class: "note" }, "Read-only. To resume: run your program again with this run id, or crukx resume " + d.run.runId + " --workflow " + d.run.workflow + (d.run.version !== "0" ? " --version " + d.run.version : "") + " -- <command>."),
  ].filter(Boolean));
}

let timer;
const refresh = () => { clearTimeout(timer); Promise.all([loadRuns(), loadDetail()]).catch((e) => { $("#meta").textContent = "Disconnected: " + e.message; }).finally(() => { timer = setTimeout(refresh, 3000); }); };
$("#status").addEventListener("change", refresh);
$("#workflow").addEventListener("input", refresh);
refresh();
</script>
</body>
</html>
`;
