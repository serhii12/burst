package view

const pageHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>burst</title>
<link rel="stylesheet" href="/app.css">
<script src="/app.js" defer></script>
</head>
<body>
<header>
<h1 id="title">burst</h1>
<p id="summary" role="status">Loading</p>
<p id="stop" hidden>Stop it in a terminal: <code id="cancel"></code></p>
</header>
<main>
<div class="wide">
<table>
<thead><tr><th>#</th><th>Task</th><th>Profile</th><th>State</th><th>Left</th><th>Review</th><th>Cleanup</th><th>Last log line</th></tr></thead>
<tbody id="rows"></tbody>
</table>
</div>
<nav id="pages" hidden><button id="back" type="button">Back</button><span id="place"></span><button id="forth" type="button">More</button></nav>
<section id="pane" hidden>
<h2 id="job"></h2>
<p id="hint" hidden>Look at the patch: <code id="apply"></code></p>
<pre id="log" tabindex="0"></pre>
</section>
<section id="sessions" hidden>
<h2>Open sessions</h2>
<p>End one in a terminal: <code>burst down LEASE</code></p>
<div class="wide">
<table>
<thead><tr><th>Lease</th><th>Name</th><th>Profile</th><th>State</th><th>Left</th></tr></thead>
<tbody id="open"></tbody>
</table>
</div>
</section>
</main>
</body>
</html>
`

const pageCSS = `:root { color-scheme: light dark; --line: #8884; --dim: #777; --good: #1a7f37; --bad: #cf222e; --busy: #0969da; }
@media (prefers-color-scheme: dark) { :root { --dim: #999; --good: #3fb950; --bad: #f85149; --busy: #58a6ff; } }
* { box-sizing: border-box; }
body { margin: 0; padding: 16px; font: 14px/1.5 system-ui, sans-serif; }
h1 { margin: 0; font-size: 18px; overflow-wrap: anywhere; }
h2 { margin: 0 0 8px; font-size: 15px; overflow-wrap: anywhere; }
p { margin: 4px 0; }
code, pre, .last { font-family: ui-monospace, monospace; font-size: 12px; }
code { user-select: all; }
.wide { margin-top: 12px; overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
th, td { padding: 4px 12px 4px 0; border-bottom: 1px solid var(--line); text-align: left; white-space: nowrap; }
th { color: var(--dim); font-weight: 500; }
.last { max-width: 48ch; overflow: hidden; text-overflow: ellipsis; color: var(--dim); }
.open { padding: 0; border: 0; background: none; color: inherit; font: inherit; text-decoration: underline; cursor: pointer; }
.good { color: var(--good); }
.bad { color: var(--bad); }
.busy { color: var(--busy); }
.dim { color: var(--dim); }
.chosen { background: #8882; }
nav { display: flex; gap: 12px; align-items: center; margin-top: 12px; }
section { margin-top: 20px; }
pre { max-height: 60vh; margin: 0; padding: 12px; overflow: auto; border: 1px solid var(--line); border-radius: 6px; white-space: pre-wrap; overflow-wrap: anywhere; }
[hidden] { display: none; }
`

// The token stays in a variable. Anywhere else, another page or a later session could find it.
const pageJS = `"use strict";
(() => {
  const token = location.hash.slice(1);
  history.replaceState(null, "", location.pathname);
  const LIMIT = 100, KEEP = 128 * 1024;
  const at = (id) => document.getElementById(id);
  const say = (id, text) => { if (at(id).textContent !== text) at(id).textContent = text; };
  let page = 0, chosen = "", next = -1, gen = "", skew = 0;

  const ask = async (path) => {
    const res = await fetch(path, { headers: { Authorization: "Bearer " + token }, cache: "no-store", credentials: "omit", redirect: "error" });
    if (!res.ok) throw Object.assign(new Error("status " + res.status), { status: res.status });
    return res.json();
  };

  const left = (row) => {
    if (!row.active && row.state !== "stalled") return "";
    return until(row.expires);
  };

  const until = (end) => {
    const s = Math.floor((Date.parse(end) - Date.now() - skew) / 1000);
    if (s <= 0) return "over";
    return s < 60 ? s + "s" : s < 6000 ? Math.floor(s / 60) + "m" : Math.floor(s / 3600) + "h";
  };

  const tone = (row) => {
    if (row.active) return "busy";
    if (row.state === "ok") return "good";
    return row.state === "queued" || row.state === "canceled" ? "dim" : "bad";
  };

  const cell = (tr, text, kind) => {
    const td = document.createElement("td");
    td.textContent = text;
    if (kind) td.className = kind;
    tr.append(td);
    return td;
  };

  const draw = (row) => {
    const tr = document.createElement("tr");
    if (row.lease && row.lease === chosen) tr.className = "chosen";
    cell(tr, row.index < 0 ? "?" : String(row.index + 1));
    const name = row.name || "job " + (row.index + 1);
    if (row.lease) {
      const open = document.createElement("button");
      open.type = "button";
      open.className = "open";
      open.dataset.lease = row.lease;
      open.textContent = name;
      open.addEventListener("click", () => pick(row, name));
      cell(tr, "").append(open);
    } else {
      cell(tr, name);
    }
    cell(tr, row.profile);
    cell(tr, row.state + (row.exit ? " (exit " + row.exit + ")" : ""), tone(row));
    cell(tr, left(row));
    cell(tr, row.verdict ? row.verdict + ", " + row.files + " files" + (row.rules.length ? ": " + row.rules.join(", ") : "") : "");
    cell(tr, row.cleanup);
    cell(tr, row.last, "last");
    return tr;
  };

  const drawSession = (x) => {
    const tr = document.createElement("tr");
    for (const text of [x.lease, x.name, x.profile, x.state, until(x.expires)]) cell(tr, text);
    return tr;
  };

  const hint = (row) => {
    at("hint").hidden = !row.patch;
    say("apply", "burst apply " + row.lease + " --check");
  };

  const show = (s) => {
    skew = Date.parse(s.now) - Date.now();
    say("title", "wave " + s.wave + (s.profiles.length ? " on " + s.profiles.join(", ") : ""));
    const parts = Object.entries(s.counts).sort((a, b) => b[1] - a[1]).map(([state, n]) => n + " " + state);
    if (s.damaged) parts.push(s.damaged + " unreadable leases");
    if (s.unreadable) parts.push(s.unreadable + " unreadable leases of unknown waves");
    if (s.pending) parts.push(s.pending + " leases not read yet");
    say("summary", (s.live ? "Running. " : "Ended. ") + s.total + " jobs" + (parts.length ? ": " + parts.join(", ") : "") + (s.partial ? " (queued jobs unknown" + (s.problem ? ": " + s.problem : "") + ")" : ""));
    at("stop").hidden = !s.live;
    say("cancel", "burst cancel --wave " + s.wave);
    const held = document.activeElement && document.activeElement.dataset ? document.activeElement.dataset.lease : "";
    at("rows").replaceChildren(...s.rows.map(draw));
    if (held) for (const b of at("rows").querySelectorAll("button")) if (b.dataset.lease === held) b.focus();
    for (const row of s.rows) if (row.lease && row.lease === chosen) hint(row);
    at("pages").hidden = s.total <= LIMIT;
    at("back").disabled = page === 0;
    at("forth").disabled = s.offset + s.rows.length >= s.total;
    at("sessions").hidden = s.sessions.length === 0;
    at("open").replaceChildren(...s.sessions.map(drawSession));
    say("place", s.rows.length ? (s.offset + 1) + " to " + (s.offset + s.rows.length) + " of " + s.total : "");
  };

  const write = (c) => {
    const log = at("log");
    const end = log.scrollHeight - log.scrollTop - log.clientHeight < 40;
    if (c.reset) log.textContent = "";
    if (c.text) log.append(c.text);
    if (log.textContent.length > KEEP) {
      const text = log.textContent.slice(-KEEP);
      log.textContent = text.slice(text.indexOf("\n") + 1);
    }
    if (end) log.scrollTop = log.scrollHeight;
    next = c.next;
    gen = c.gen;
  };

  const loop = (work) => {
    let timer = 0, running = false, again = false;
    const run = async () => {
      if (running) { again = true; return; }
      clearTimeout(timer);
      running = true;
      let pause = 1000;
      try {
        if (!document.hidden) await work();
      } catch (err) {
        pause = problem(err);
      }
      running = false;
      if (again) { again = false; run(); return; }
      if (pause) timer = setTimeout(run, pause);
    };
    return run;
  };

  const problem = (err) => {
    if (err.status === 401) { say("summary", "This link is not valid any more. Open the one that burst ui printed."); return 0; }
    if (err.status === 410) { say("summary", "This wave was removed."); at("rows").replaceChildren(); return 0; }
    if (err.status !== 404 && err.status !== 429) say("summary", "No answer from burst ui. Trying again.");
    return 5000;
  };

  const table = loop(async () => show(await ask("/api/snapshot?limit=" + LIMIT + "&page=" + page)));
  const tail = loop(async () => {
    const id = chosen;
    if (!id) return;
    const c = await ask("/api/log?lease=" + id + (next < 0 ? "&tail=65536" : "&from=" + next + (gen ? "&gen=" + gen : "")));
    if (id === chosen) write(c);
  });

  const pick = (row, name) => {
    chosen = row.lease;
    next = -1;
    gen = "";
    at("pane").hidden = false;
    say("job", name + " (" + row.lease + ")");
    at("log").textContent = "";
    hint(row);
    table();
    tail();
  };

  const turn = (by) => { page = Math.max(0, page + by); table(); };
  at("back").addEventListener("click", () => turn(-1));
  at("forth").addEventListener("click", () => turn(1));
  document.addEventListener("visibilitychange", () => { if (!document.hidden) { table(); tail(); } });
  if (!token) { say("summary", "The token is missing. Open the link that burst ui printed."); return; }
  table();
  tail();
})();
`
