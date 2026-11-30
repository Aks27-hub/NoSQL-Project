/* NASA log ETL console. Plain JS, no libraries, works offline.
   Talks only to ui/server.py: /api/info, /api/env, /api/runs, /api/compare, /api/db, /api/jobs. */
"use strict";

// ====================================================================== team (edit names here)
const TEAM = [
  { name: "", role: "MapReduce pipeline + reporting module",
    did: ["Hadoop Streaming jobs for parsing and Q1–Q3", "report.py: results and run metadata from PostgreSQL"] },
  { name: "", role: "Pig pipeline + orchestrator and batching",
    did: ["Pig Latin ingest and finalize scripts", "orchestrator.py: engine selection, batches from ID 1, runtime"] },
  { name: "", role: "Hive pipeline + database schema and loader",
    did: ["HiveQL ingest, malformed and finalize scripts", "PostgreSQL schema, the unified DB loader and its validation"] },
  { name: "", role: "MongoDB pipeline + parsing rules and equivalence",
    did: ["Aggregation pipelines for parsing and Q1–Q3", "shared regex, 51 test vectors, reference implementation"] },
];

// ====================================================================== helpers
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const SVGNS = "http://www.w3.org/2000/svg";

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") node.className = v;
    else if (k === "style") node.setAttribute("style", v);
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat(Infinity)) {
    if (c === null || c === undefined || c === false) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}
function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs)) if (v !== null && v !== undefined) node.setAttribute(k, v);
  for (const c of children.flat()) if (c !== null && c !== undefined) node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return node;
}
function fill(node, ...kids) { node.replaceChildren(...kids.flat(Infinity).filter((k) => k !== null && k !== undefined && k !== false)); }
const int = (n) => (n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US"));
const secs = (s, d = 1) => (s === null || s === undefined ? "–" : `${Number(s).toFixed(d)} s`);
const num = (n, d) => (n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }));
const pct = (r) => `${(r * 100).toFixed(2)}%`;
const PIPES = ["mapreduce", "pig", "hive", "mongodb"];
const ENGINE = {
  mapreduce: { label: "MapReduce", how: "Hadoop Streaming jobs: mappers parse, reducers aggregate", code: "pipelines/mapreduce/" },
  pig: { label: "Pig", how: "Pig Latin scripts: REGEX_EXTRACT_ALL, GROUP, ORDER … LIMIT", code: "pipelines/pig/" },
  hive: { label: "Hive", how: "HiveQL through beeline: RegexSerDe table, GROUP BY queries", code: "pipelines/hive/" },
  mongodb: { label: "MongoDB", how: "Aggregation pipelines: $regexFind, $group, $merge", code: "pipelines/mongodb/" },
};
const LABEL = (p) => (ENGINE[p] ? ENGINE[p].label : p);
const swatch = (p) => el("span", { class: "dot-sw", style: `background: var(--p-${p})` });
const badge = (text, cls) => el("span", { class: `badge ${cls}` }, text);
const statusBadge = (s) => badge(s, s === "SUCCESS" ? "ok" : s === "FAILED" ? "bad" : "warn");
const INPUT_INFO = {
  full: "Both official files, NASA_access_log_Jul95.gz and NASA_access_log_Aug95.gz: 3,461,613 records.",
  jul: "NASA_access_log_Jul95.gz only: 1,891,715 records.",
  aug: "NASA_access_log_Aug95.gz only: 1,569,898 records.",
  vectors: "The 51 test lines of common/test_vectors.json, including deliberately broken ones: a run of a few seconds.",
};

async function api(path, opts = {}) {
  const res = await fetch(path, {
    method: opts.method || "GET",
    headers: opts.body ? { "Content-Type": "application/json" } : {},
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  const data = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
  if (!res.ok) throw new Error(data && data.error ? data.error : `HTTP ${res.status}`);
  return data;
}
const notice = (text, cls = "err") => el("div", { class: `notice ${cls}` }, text);
const empty = (title, text) => el("div", { class: "empty" }, el("b", {}, title), text || "");
function store(key, value) {
  try { if (value === undefined) return JSON.parse(localStorage.getItem(key)); localStorage.setItem(key, JSON.stringify(value)); }
  catch { return undefined; }
}

// ====================================================================== state
const S = {
  info: null, env: null, runs: [], job: null, source: null, handlers: {}, page: "overview",
  pipeline: store("pipeline") || "hive",
  input: "full",
  resultsTab: "q1",
};
const envReady = (p) => !!S.env && [...S.env.shared, ...S.env.pipelines[p]].every((i) => i.ok);
const envMissing = (p) => (S.env ? [...S.env.shared, ...S.env.pipelines[p]].filter((i) => !i.ok).map((i) => i.name) : []);

// ====================================================================== router
const PAGES = ["overview", "run", "results", "compare", "correctness", "database", "system"];
function showPage(name) {
  if (!PAGES.includes(name)) name = "overview";
  S.page = name;
  $$(".page").forEach((p) => (p.hidden = p.id !== `page-${name}`));
  $$("#nav a").forEach((a) => a.classList.toggle("on", a.dataset.page === name));
  window.scrollTo(0, 0);
  ({ overview: loadOverview, run: renderRunForm, results: () => loadResults(), compare: loadCompare,
     correctness: renderCheckForm, database: loadDatabase, system: () => loadEnv() }[name])();
}
window.addEventListener("hashchange", () => showPage(location.hash.slice(1)));

// ====================================================================== environment
async function ensureEnv(force = false) {
  if (S.env && !force) return S.env;
  S.env = await api("/api/env");
  return S.env;
}
async function refreshRuns() {
  S.runs = await api("/api/runs");
  return S.runs;
}

// ====================================================================== OVERVIEW
function renderFlow() {
  const arrow = () => el("div", { class: "flow-arrow", "aria-hidden": "true" }, "→");
  const box = (title, text, cls = "") => el("div", { class: `flow-box ${cls}` }, el("b", {}, title), el("span", {}, text));
  fill($("#flow"),
    box("Raw NASA logs", "Jul95.gz + Aug95.gz, read as they are"), arrow(),
    box("Orchestrator", "engine choice, batches with IDs 1…N, runtime timer"), arrow(),
    el("div", { class: "flow-box engines" }, PIPES.map((p) => el("div", { class: "flow-engine" }, swatch(p), LABEL(p)))), arrow(),
    box("DB loader", "validates counts and results, one transaction per step"), arrow(),
    box("PostgreSQL", "runs, batches, malformed records, Q1–Q3", "db"), arrow(),
    box("Report", "results + runtime and batch statistics"));
}
function renderTeam() {
  fill($("#team"), TEAM.map((m, i) => el("div", { class: "member" },
    el("div", { class: "who" }, `Member ${i + 1}`),
    el("h3", {}, m.name || m.role.split(" + ")[0]),
    el("p", { class: "muted", style: "margin:0 0 8px;font-size:13px" }, m.name ? m.role : m.role.split(" + ").slice(1).join(" + ")),
    el("ul", {}, m.did.map((d) => el("li", {}, d))))));
}
function latestByPipeline(runs) {
  const out = {};
  for (const r of runs) if (r.status === "SUCCESS" && !out[r.pipeline_name]) out[r.pipeline_name] = r;
  return out;
}
async function loadOverview() {
  renderFlow();
  renderTeam();
  const [env, runs, cmp] = await Promise.allSettled([ensureEnv(), refreshRuns(), api("/api/compare")]);
  const runList = runs.status === "fulfilled" ? runs.value : [];
  const latest = latestByPipeline(runList);

  // engines
  const ready = env.status === "fulfilled" ? PIPES.filter(envReady).length : null;
  $("#engines-note").textContent = ready === null ? "" : `${ready} of 4 ready on this machine`;
  fill($("#engine-grid"), PIPES.map((p) => {
    const r = latest[p];
    const state = env.status !== "fulfilled" ? badge("unknown", "neutral") : envReady(p) ? badge("ready", "ok") : badge("not ready", "bad");
    return el("div", { class: "engine-card", style: `--c: var(--p-${p})` },
      el("h3", {}, el("span", {}, LABEL(p)), state),
      el("p", {}, ENGINE[p].how),
      el("div", { class: "meta-line" }, "Code: ", el("b", {}, ENGINE[p].code)),
      el("div", { class: "meta-line" }, r ? ["Latest run: ", el("b", {}, secs(r.runtime_seconds)), ` at batch size ${int(r.configured_batch_size)}`]
        : "No stored run yet"),
      el("a", { class: "btn btn-sm", href: "#run", onclick: () => { S.pipeline = p; store("pipeline", p); } }, `Run ${LABEL(p)}`));
  }));

  // checklist
  const anyRun = runList.find((r) => r.status === "SUCCESS");
  const okRuns = runList.filter((r) => r.status === "SUCCESS").length;
  let identical = null, sameBs = null, pipelinesCompared = 0;
  if (cmp.status === "fulfilled" && cmp.value.latest) {
    pipelinesCompared = cmp.value.latest.length;
    sameBs = new Set(cmp.value.latest.map((r) => r.configured_batch_size)).size === 1;
    identical = cmp.value.checks.length ? cmp.value.checks.every((c) => c.checks.every((q) => q.identical)) : null;
  }
  const st = (ok, text) => (ok === null ? badge(text || "no data yet", "neutral") : ok ? badge(text || "shown", "ok") : badge(text || "check", "warn"));
  const rows = [
    ["Interface to select exactly one of the four engines", "Pick an engine, a batch size and run the complete ETL", "#run", "Run a pipeline", st(true, "available")],
    ["Core processing genuinely in the selected engine", "Each engine’s own scripts parse and aggregate; its output log is shown live", "#overview", "The four engines",
      ready === null ? st(null) : st(ready === 4, `${ready}/4 engines ready`)],
    ["Same parsing rules everywhere; the 9 structured fields; “-” bytes = 0", "Rules, and a test of every engine on 51 known lines", "#correctness", "Correctness", st(true, "available")],
    ["Malformed records counted and reported, not dropped", "Count per batch and run, plus each malformed line with its record number", "#results", "Results › Malformed",
      anyRun ? st(true, `${int(anyRun.total_malformed)} in latest run`) : st(null)],
    ["Query 1, 2 and 3 with the required output columns", "Daily traffic · Top 20 resources · Hourly errors, as charts and tables", "#results", "Results & report", st(anyRun ? true : null)],
    ["Results in PostgreSQL with pipeline name, run ID, batch ID, execution time", "Every stored run and the schema that enforces it", "#database", "Database",
      runs.status === "fulfilled" ? st(okRuns > 0, `${okRuns} successful run${okRuns === 1 ? "" : "s"} stored`) : st(false, "database unreachable")],
    ["Report: pipeline, query name, runtime, batch ID, batch size, average batch size", "Read back from PostgreSQL for any stored run", "#results", "Results & report", st(anyRun ? true : null)],
    ["Batches: IDs from 1, last smaller batch counted, average = records ÷ non-empty batches", "Live batch table while running; batch list per stored run", "#run", "Run a pipeline", st(anyRun ? true : null)],
    ["Runtime from reading the input until the results are in PostgreSQL", "Timer of the run; stored with the run", "#run", "Run a pipeline", st(anyRun ? true : null)],
    ["Same batch size for every engine in a comparison", "The comparison warns when batch sizes differ", "#compare", "Compare pipelines",
      sameBs === null ? st(null) : st(sameBs, sameBs ? "same batch size" : "batch sizes differ")],
    ["Engine can be switched with identical query outputs", "Every Q1/Q2/Q3 row of each engine compared with the others", "#compare", "Compare pipelines",
      identical === null ? st(null, pipelinesCompared < 2 ? "needs 2+ engines" : "no data yet") : st(identical, identical ? `identical across ${pipelinesCompared}` : "differences")],
    ["Relational schema and load scripts", "schema/postgres_schema.sql and db_loader/, shown live from the database", "#database", "Database", st(true, "available")],
  ];
  fill($("#checklist"), el("div", { class: "table-wrap", style: "max-height:none" }, el("table", { class: "checklist" },
    el("thead", {}, el("tr", {}, el("th", {}, "Requirement (project statement)"), el("th", {}, "Status"), el("th", {}, "Where"))),
    el("tbody", {}, rows.map(([req, how, href, where, status]) => el("tr", {},
      el("td", { class: "req" }, req, el("small", {}, how)), el("td", {}, status),
      el("td", { class: "where" }, el("a", { href }, `${where} →`))))))));
}

// ====================================================================== jobs (shared)
function setBusy(job) {
  S.job = job;
  const running = !!job && job.state === "running";
  $("#job-pill").hidden = !running;
  if (running) {
    $("#job-pill-title").textContent = job.title;
    $("#job-pill-open").setAttribute("href", job.kind === "check" ? "#correctness" : job.kind === "run" ? "#run" : "#results");
  }
  $$("[data-stop]").forEach((b) => { if (b.closest("#job-pill")) return; b.hidden = !running; });
  ["#run-start", "#check-start"].forEach((s) => ($(s).disabled = running));
  $$("[data-needs-idle]").forEach((b) => (b.disabled = running));
}
setInterval(() => {
  if (S.job && S.job.state === "running") $("#job-pill-clock").textContent = `${(Date.now() / 1000 - S.job.started).toFixed(1)} s`;
}, 250);
async function startJob(body) {
  try {
    const job = await api("/api/jobs", { method: "POST", body });
    attach(job);
    return job;
  } catch (e) { alert(e.message); return null; }
}
function attach(job) {
  if (S.source) S.source.close();
  setBusy(job);
  const h = S.handlers[job.kind];
  h.begin(job);
  const src = new EventSource(`/api/jobs/${job.id}/events?from=0`);
  S.source = src;
  let seen = -1;  // after an automatic reconnect the server replays from 0: skip what we have
  src.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (d.i <= seen) return;
    seen = d.i;
    h.line(d.line, job);
  };
  src.addEventListener("end", (e) => {
    src.close();
    S.source = null;
    const final = JSON.parse(e.data);
    setBusy(final);
    h.end(final);
  });
}
document.addEventListener("click", async (e) => {
  const b = e.target.closest("[data-stop]");
  if (!b || !S.job) return;
  b.disabled = true;
  try { await api(`/api/jobs/${S.job.id}/stop`, { method: "POST", body: {} }); } catch (err) { alert(err.message); }
  b.disabled = false;
});
function logLine(pre, line) {
  const cls = line.startsWith("$ ") ? "cmd" : /FAILED|Error|error:|Traceback|DIFFERENT/.test(line) ? "err"
    : /RUN COMPLETED|IDENTICAL|RUNTIME/.test(line) ? "hi" : null;
  pre.append(el("span", { class: cls }, line + "\n"));
  if (pre.childNodes.length > 4000) pre.firstChild.remove();
  pre.scrollTop = pre.scrollHeight;
}

// ====================================================================== RUN: form
function optionLines() { return $("#run-opts").value.split("\n").map((s) => s.trim()).filter(Boolean); }
async function renderRunForm() {
  drawEnginePick();
  updateHints();
  updateCommand();
  try { await ensureEnv(); drawEnginePick(); } catch { /* shown as unknown */ }
}
function drawEnginePick() {
  fill($("#run-pipelines"), PIPES.map((p) => {
    const miss = envMissing(p);
    const state = !S.env ? badge("checking…", "neutral") : miss.length ? badge(`missing: ${miss.join(", ")}`, "bad") : badge("ready", "ok");
    return el("label", { class: `engine-opt ${p === S.pipeline ? "on" : ""}`, style: `--c: var(--p-${p})` },
      el("input", { type: "radio", name: "pipeline", value: p, checked: p === S.pipeline }),
      el("span", { class: "name" }, swatch(p), LABEL(p)),
      el("span", { class: "how" }, ENGINE[p].how),
      el("span", { class: "state" }, state));
  }));
}
$("#run-pipelines").addEventListener("change", (e) => {
  if (e.target.name !== "pipeline") return;
  S.pipeline = e.target.value;
  store("pipeline", S.pipeline);
  $$(".engine-opt").forEach((o) => o.classList.toggle("on", o.querySelector("input").checked));
  updateCommand();
});
function runParams() {
  return {
    kind: "run",
    pipeline: S.pipeline,
    batch_size: parseInt($("#run-bs").value, 10),
    input: S.input,
    dry_run: !$("#run-store").checked,
    options: optionLines(),
  };
}
function updateHints() {
  const bs = parseInt($("#run-bs").value, 10);
  const total = S.info ? S.info.expected_records[S.input] : null;
  $$("#bs-presets .chip").forEach((c) => c.classList.toggle("on", +c.dataset.bs === bs));
  if (bs > 0 && total) {
    const n = Math.ceil(total / bs), last = total - (n - 1) * bs;
    $("#bs-hint").textContent = `${int(n)} batch${n === 1 ? "" : "es"}` + (n > 1 ? ` (IDs 1–${n}; the last one holds ${int(last)} records).` : ".") +
      " Use the same batch size for every engine you compare.";
  } else $("#bs-hint").textContent = "";
  $("#input-hint").textContent = INPUT_INFO[S.input];
  $$("#run-input button").forEach((b) => b.classList.toggle("on", b.dataset.input === S.input));
}
function updateCommand() {
  const p = runParams();
  const inputs = { full: "", jul: " -i data/NASA_access_log_Jul95.gz", aug: " -i data/NASA_access_log_Aug95.gz", vectors: " -i work/ui/test_vectors.log" }[p.input];
  $("#run-cmd").textContent = `python orchestrator.py -p ${p.pipeline} -b ${p.batch_size || "?"}${inputs}${p.dry_run ? " --dry-run" : ""}` +
    p.options.map((o) => ` --opt ${o}`).join("");
}
$("#run-form").addEventListener("input", () => { updateHints(); updateCommand(); });
$("#run-form").addEventListener("change", () => { updateHints(); updateCommand(); });
$("#bs-presets").addEventListener("click", (e) => {
  const c = e.target.closest("[data-bs]");
  if (!c) return;
  $("#run-bs").value = c.dataset.bs;
  store("batch-size", c.dataset.bs);
  updateHints(); updateCommand();
});
$("#run-input").addEventListener("click", (e) => {
  const b = e.target.closest("[data-input]");
  if (!b) return;
  S.input = b.dataset.input;
  updateHints(); updateCommand();
});
$("#run-bs").addEventListener("change", () => store("batch-size", $("#run-bs").value));
$("#run-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const p = runParams();
  if (!(p.batch_size > 0)) return alert("Enter a batch size.");
  startJob(p);
});

// ====================================================================== RUN: live view
const STEPS = ["prepare", "ingest", "final", "store"];
S.handlers.run = {
  begin(job) {
    this.job = job;
    this.batches = 0; this.records = 0; this.malformed = 0; this.summary = {}; this.failed = null;
    $("#run-live").hidden = false;
    $("#run-log").replaceChildren();
    $("#run-batches tbody").replaceChildren();
    $("#run-outcome").replaceChildren();
    $("#run-log-wrap").open = false;
    const p = job.params;
    const inputShort = { full: "full dataset", jul: "July only", aug: "August only", vectors: "51 test lines" }[p.input];
    $("#run-title").textContent = `${LABEL(p.pipeline)} · batch size ${int(p.batch_size)} · ${inputShort}` +
      (p.dry_run ? " · dry run (not stored)" : " · stored in PostgreSQL");
    $("#run-steps li[data-step=store] b").textContent = p.dry_run ? "Validated" : "Stored";
    $("#run-steps li[data-step=store] small").textContent = p.dry_run ? "dry run, not stored" : "committed to PostgreSQL";
    this.step("prepare", "Starting the engine (not timed)");
    $("#run-bar").className = "progress-bar";
    $("#run-bar").style.width = "0";
    this.kpis();
    clearInterval(this.timer);
    this.timer = setInterval(() => this.clock(), 200);
    this.clock();
    if (S.page === "run") $("#run-live").scrollIntoView({ behavior: "smooth", block: "start" });
  },
  step(name, phaseText, state = "active") {
    const idx = STEPS.indexOf(name);
    $$("#run-steps li").forEach((li, i) => {
      li.className = i < idx ? "done" : i === idx ? state : "";
    });
    if (phaseText) $("#run-phase").textContent = phaseText;
  },
  clock(end) { $("#run-clock").textContent = ((end || Date.now() / 1000) - this.job.started).toFixed(1); },
  kpis() {
    const exp = this.job.params.expected_records;
    const share = exp ? Math.min(1, this.records / exp) : 0;
    if (!$("#run-bar").classList.contains("final")) $("#run-bar").style.width = `${(share * 100).toFixed(1)}%`;
    const k = (lab, val, sub) => el("div", { class: "kpi" }, el("span", { class: "lab" }, lab), el("span", { class: "val" }, val), el("span", { class: "sub" }, sub || ""));
    fill($("#run-kpis"),
      k("Records ingested", int(this.records), `of ${int(exp)} (${(share * 100).toFixed(0)}%)`),
      k("Batches", int(this.batches), this.batches ? `IDs 1–${this.batches}` : "starting at ID 1"),
      k("Malformed", int(this.malformed), "counted, not dropped"),
      k("Average batch size", this.batches ? num(this.records / this.batches, 2) : "–", "records ÷ non-empty batches"));
  },
  line(line) {
    logLine($("#run-log"), line);
    let m;
    if ((m = line.match(/\[orchestrator\] batch\s+(\d+):\s+(\d+) records,\s+(\d+) malformed,\s+([\d.]+)s/))) {
      this.batches = +m[1]; this.records += +m[2]; this.malformed += +m[3];
      this.step("ingest", `Ingesting batch ${m[1]} inside ${LABEL(this.job.params.pipeline)}`);
      const tb = $("#run-batches tbody");
      tb.append(el("tr", {}, el("td", { class: "n" }, m[1]), el("td", { class: "n" }, int(m[2])),
        el("td", { class: "n" }, int(m[3])), el("td", { class: "n" }, Number(m[4]).toFixed(2))));
      tb.closest(".table-wrap").scrollTop = 1e9;
      this.kpis();
    } else if (/running final aggregation/.test(line)) {
      this.step("final", "Computing Q1, Q2 and Q3 over all batches");
      $("#run-bar").style.width = "100%";
      $("#run-bar").classList.add("final");
    } else if (/RUN COMPLETED/.test(line)) {
      this.step("store", "Completed", "done");
    } else if ((m = line.match(/RUN FAILED - (.*)$/))) {
      this.failed = m[1];
    } else if ((m = line.match(/RUNTIME\s*:\s*([\d.]+) s/))) {
      this.summary.runtime = +m[1];
    } else if ((m = line.match(/final aggregation\s*:\s*([\d.]+) s/))) {
      this.summary.final = +m[1];
    } else if ((m = line.match(/records processed\s*:\s*(\d+)\s+\(parsed (\d+), malformed (\d+)\)/))) {
      Object.assign(this.summary, { records: +m[1], parsed: +m[2], malformed: +m[3] });
    } else if ((m = line.match(/batches\s*:\s*(\d+) x (\d+) \(avg batch size ([\d.]+)\)/))) {
      Object.assign(this.summary, { batches: +m[1], bs: +m[2], avg: +m[3] });
    } else if ((m = line.match(/result rows\s*:\s*Q1=(\d+)\s+Q2=(\d+)\s+Q3=(\d+)/))) {
      this.summary.rows = [m[1], m[2], m[3]];
    }
  },
  end(job) {
    clearInterval(this.timer);
    this.clock(job.finished);
    const r = job.result || {};
    const bar = $("#run-bar");
    bar.classList.remove("final");
    if (job.state !== "done") {
      const cur = $$("#run-steps li").findIndex((li) => li.classList.contains("active"));
      $$("#run-steps li").forEach((li, i) => { if (i === Math.max(0, cur)) li.className = "failed"; });
      $("#run-phase").textContent = job.state === "stopped" ? "Stopped" : "Failed";
      bar.className = "progress-bar bad"; bar.style.width = "100%";
      $("#run-log-wrap").open = true;
      fill($("#run-outcome"), el("div", { class: "outcome bad" },
        el("h3", {}, job.state === "stopped" ? "Run stopped" : "Run failed"),
        el("p", { class: "mono" }, this.failed || r.error || `exit code ${r.exit_code}`),
        el("p", { class: "muted" }, "The engine output below has the details. The run is recorded as FAILED in PostgreSQL.")));
      return;
    }
    this.step("store", "Completed", "done");
    $$("#run-steps li").forEach((li) => (li.className = "done"));
    bar.className = "progress-bar ok"; bar.style.width = "100%";
    const s = this.summary;
    const fact = (lab, val, note, cls = "") => el("div", { class: `fact ${cls}` }, el("span", { class: "lab" }, lab),
      el("span", { class: "val" }, val), note ? el("span", { class: "note" }, note) : null);
    const box = el("div", { class: "outcome" },
      el("h3", {}, "✓ ", `${LABEL(job.params.pipeline)} run completed`, job.params.dry_run ? " — dry run, results validated but not stored" : " — results stored in PostgreSQL"),
      el("div", { class: "summary-grid", style: "margin-top:12px" },
        fact("Runtime", secs(s.runtime, 2), "input read → results committed", "hl"),
        fact("Final Q1–Q3 step", secs(s.final, 2), "inside the runtime"),
        fact("Batches", int(s.batches), `size ${int(s.bs)} · average ${num(s.avg, 2)}`),
        fact("Records", int(s.records), `${int(s.parsed)} parsed`),
        fact("Malformed", int(s.malformed), "counted and listed"),
        fact("Result rows", s.rows ? `${s.rows[0]} · ${s.rows[1]} · ${s.rows[2]}` : "–", "Q1 · Q2 · Q3")),
      el("p", { class: "muted", style: "margin-top:10px" }, "Run ID ", el("code", {}, r.run_id || "–")),
      el("div", { class: "actions" },
        !job.params.dry_run ? el("button", { class: "btn btn-primary", type: "button", onclick: () => openRun(r.run_id) }, "Open the report") : null,
        r.final_results ? el("button", { class: "btn", type: "button", "data-needs-idle": true, onclick: () => startVerify(r.run_id, box) }, "Check against the reference") : null),
      el("div", { class: "verify-slot" }));
    fill($("#run-outcome"), box);
    if (!job.params.dry_run) refreshRuns().catch(() => {});
  },
};

// ====================================================================== reference check of one run
let verifyBox = null;
function startVerify(runId, container) {
  verifyBox = container.querySelector(".verify-slot") || container;
  startJob({ kind: "verify", run_id: runId });
}
S.handlers.verify = {
  begin(job) {
    if (!verifyBox || !document.contains(verifyBox)) verifyBox = $("#results-body .verify-slot") || $("#run-outcome");
    this.pre = el("pre", { class: "log", style: "height:150px" });
    fill(verifyBox, el("div", { class: "verdict wait" }, el("span", { class: "lab" }, "Reference check"),
      el("div", { class: "word" }, "running…"), el("div", { class: "detail" }, "tools/reference.py --compare, same input files")),
      el("details", { class: "log-wrap", style: "margin-top:8px" }, el("summary", {}, "Command output"), this.pre));
  },
  line(line) { logLine(this.pre, line); },
  end(job) {
    const v = (job.result && job.result.verdict) || (job.state === "failed" ? "ERROR" : "?");
    const ok = v === "IDENTICAL";
    verifyBox.firstChild.replaceWith(el("div", { class: `verdict ${ok ? "ok" : "bad"}` }, el("span", { class: "lab" }, "Reference check"),
      el("div", { class: "word" }, ok ? "✓ IDENTICAL" : v),
      el("div", { class: "detail" }, ok ? "every Q1, Q2 and Q3 row matches the independent Python reference" : (job.result.error || "see the command output"))));
  },
};

// ====================================================================== RESULTS
function runLabel(r) {
  const when = (r.started_at || "").slice(0, 16);
  return `${LABEL(r.pipeline_name)} · batch size ${int(r.configured_batch_size)} · ${int(r.total_records)} records · ` +
    `${r.runtime_seconds !== null ? secs(r.runtime_seconds) : r.status} · ${when}${r.status !== "SUCCESS" ? ` · ${r.status}` : ""}`;
}
function openRun(runId) {
  store("results-run", runId);
  if (S.page === "results") loadResults(true); else location.hash = "#results";
}
async function loadResults(force) {
  const sel = $("#results-run"), body = $("#results-body");
  try { await refreshRuns(); }
  catch (e) { sel.replaceChildren(); fill(body, notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
  if (!S.runs.length) {
    sel.replaceChildren();
    fill(body, empty("No runs stored yet", el("span", {}, "Start one on ", el("a", { href: "#run" }, "Run a pipeline"), " with “Store the results in PostgreSQL” switched on.")));
    return;
  }
  const wanted = store("results-run");
  const latestOk = S.runs.find((r) => r.status === "SUCCESS") || S.runs[0];
  const pick = S.runs.some((r) => r.run_id === wanted) ? wanted : latestOk.run_id;
  fill(sel, S.runs.map((r) => el("option", { value: r.run_id, selected: r.run_id === pick }, runLabel(r))));
  if (force || body.dataset.run !== pick) renderRun(pick);
}
$("#results-run").addEventListener("change", (e) => { store("results-run", e.target.value); renderRun(e.target.value); });
$("#results-refresh").addEventListener("click", () => loadResults(true));

async function renderRun(runId) {
  const body = $("#results-body");
  body.dataset.run = runId;
  fill(body, el("p", { class: "muted" }, "Loading…"));
  let d;
  try { d = await api(`/api/runs/${encodeURIComponent(runId)}`); }
  catch (e) { fill(body, notice(e.message)); return; }
  const s = d.summary;
  const fact = (lab, val, note, cls = "", vcls = "") => el("div", { class: `fact ${cls}` }, el("span", { class: "lab" }, lab),
    el("span", { class: `val ${vcls}` }, val), note ? el("span", { class: "note" }, note) : null);

  const summary = el("div", { class: "card" },
    el("div", { class: "card-head" },
      el("h2", {}, "Run summary"),
      el("div", { style: "display:flex;gap:8px;align-items:center" }, statusBadge(s.status),
        el("button", { class: "btn btn-sm", type: "button", "data-needs-idle": true, disabled: S.job && S.job.state === "running",
          onclick: (e) => startVerify(s.run_id, e.target.closest(".card")) }, "Check against the reference"))),
    el("div", { class: "summary-grid" },
      fact("Pipeline", [swatch(s.pipeline_name), LABEL(s.pipeline_name)], null, "", "text"),
      fact("Runtime", secs(s.runtime_seconds, 3), "input read → results committed", "hl", "big"),
      fact("Final Q1–Q3 step", secs(s.final_aggregation_seconds, 3), "part of the runtime"),
      fact("Batch size", int(s.configured_batch_size), "configured"),
      fact("Batches", int(s.num_batches), s.num_batches ? `batch IDs 1 … ${s.num_batches}` : null),
      fact("Average batch size", num(s.avg_batch_size, 2), "records ÷ non-empty batches"),
      fact("Records", int(s.total_records), `${int(s.total_parsed)} parsed`),
      fact("Malformed", int(s.total_malformed), "counted, not dropped")),
    el("div", { class: "run-meta" },
      el("span", {}, "Run ID ", el("b", {}, s.run_id)),
      el("span", {}, "Started ", el("b", {}, s.started_at || "–")),
      el("span", {}, "Results committed ", el("b", {}, s.finalized_at || "–")),
      el("span", {}, "Input ", el("b", {}, (s.input_files || "").split(",").map((f) => f.split(/[\\/]/).pop()).join(", ")))),
    s.error_message ? notice(s.error_message) : null,
    el("div", { class: "verify-slot" }));

  const q1 = d.q1_daily_traffic, q2 = d.q2_top_resources, q3 = d.q3_hourly_errors;
  const qmeta = (title, q) => q.meta ? el("div", { class: "qmeta" },
    el("span", {}, "Query ", el("b", {}, title)), el("span", {}, "Pipeline ", el("b", {}, q.meta.pipeline_name)),
    el("span", {}, "Run ID ", el("b", {}, runId)), el("span", {}, "Batch ID ", el("b", {}, q.meta.batch_id), ` (covers batches 1–${q.meta.batch_id})`),
    el("span", {}, "Executed at ", el("b", {}, q.meta.executed_at)), el("span", {}, "Runtime ", el("b", {}, secs(s.runtime_seconds, 3))),
    el("span", {}, "Batch size ", el("b", {}, int(s.configured_batch_size))), el("span", {}, "Avg batch size ", el("b", {}, num(s.avg_batch_size, 2))),
    el("span", {}, "Rows ", el("b", {}, int(q.rows.length)))) : notice("No rows stored for this query.", "");

  const panes = {
    q1: () => [el("div", { class: "qtitle" }, el("h2", {}, "Query 1 · Daily traffic summary"),
        el("span", { class: "legend" }, el("span", {}, el("i", { style: "background:var(--accent)" }), "all requests"), el("span", {}, el("i", { style: "background:var(--bad)" }), "status 400–599"))),
      el("p", { class: "qcols" }, "For each log date and status code: number of requests and bytes transferred. Columns: log_date, status_code, request_count, total_bytes."),
      qmeta("Daily traffic summary", q1),
      q1.rows.length ? el("div", { class: "figure" }, dailyChart(q1.rows), el("div", { class: "caption" }, "Requests per day (top) and requests with status 400–599 on their own scale (bottom). Hatched days have no log lines in the dataset; hover for values.")) : null,
      tableOf(q1.rows, [["log_date", "log_date"], ["status_code", "status_code", "n"], ["request_count", "request_count", "n", int], ["total_bytes", "total_bytes", "n", int]])],
    q2: () => {
      const maxReq = Math.max(1, ...q2.rows.map((r) => r.request_count));
      return [el("div", { class: "qtitle" }, el("h2", {}, "Query 2 · Top 20 requested resources")),
        el("p", { class: "qcols" }, "The 20 resource paths with the most requests, with their bytes and distinct hosts. Columns: resource_path, request_count, total_bytes, distinct_host_count."),
        qmeta("Top requested resources", q2),
        el("div", { class: "table-wrap", style: "max-height:none" }, el("table", { class: "num" },
          el("thead", {}, el("tr", {}, el("th", { class: "n" }, "rank"), el("th", {}, "resource_path"), el("th", { class: "n" }, "request_count"),
            el("th", { class: "n" }, "total_bytes"), el("th", { class: "n" }, "distinct_host_count"))),
          el("tbody", {}, q2.rows.map((r) => el("tr", {},
            el("td", { class: "n" }, r.rank_no), el("td", { class: "path" }, r.resource_path),
            el("td", { class: "n bar-cell", style: "min-width:160px" }, el("span", { class: "b", style: `width:${(100 * r.request_count / maxReq).toFixed(1)}%` }), el("span", {}, int(r.request_count))),
            el("td", { class: "n" }, int(r.total_bytes)), el("td", { class: "n" }, int(r.distinct_host_count)))))))];
    },
    q3: () => [el("div", { class: "qtitle" }, el("h2", {}, "Query 3 · Hourly error analysis")),
      el("p", { class: "qcols" }, "For each log date and hour: requests with status 400–599, all requests, error rate and distinct error hosts. Columns: log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts."),
      qmeta("Hourly error analysis", q3),
      q3.rows.length ? el("div", { class: "figure" }, heatmap(q3.rows)) : null,
      tableOf(q3.rows, [["log_date", "log_date"], ["log_hour", "log_hour", "n"], ["error_request_count", "error_request_count", "n", int],
        ["total_request_count", "total_request_count", "n", int], ["error_rate", "error_rate", "n", (v) => Number(v).toFixed(6)], ["distinct_error_hosts", "distinct_error_hosts", "n", int]])],
    batches: () => [el("div", { class: "qtitle" }, el("h2", {}, "Batches")),
      el("p", { class: "qcols" }, `Batch IDs start at 1 and increase by one; the last batch may be smaller and still counts. Average batch size = ${int(s.total_records)} records ÷ ${int(s.num_batches)} non-empty batches = ${num(s.avg_batch_size, 2)}.`),
      el("div", { class: "table-wrap" }, el("table", { class: "num" },
        el("thead", {}, el("tr", {}, ["batch_id", "records", "parsed", "malformed", "seconds", "executed_at"].map((h, i) => el("th", { class: i < 5 ? "n" : "" }, h)))),
        el("tbody", {}, d.batches.map((b) => el("tr", {},
          el("td", { class: "n" }, b.batch_id), el("td", { class: "n" }, int(b.record_count)), el("td", { class: "n" }, int(b.parsed_count)),
          el("td", { class: "n" }, int(b.malformed_count)), el("td", { class: "n" }, num(b.batch_runtime_seconds, 3)), el("td", {}, b.executed_at))))))],
    malformed: () => {
      const mal = d.malformed_records;
      return [el("div", { class: "qtitle" }, el("h2", {}, `Malformed records (${int(s.total_malformed)})`)),
        el("p", { class: "qcols" }, "Lines that do not match the shared log-line pattern. They are counted, listed here with their position in the input, and kept out of Q1–Q3 — never dropped silently."),
        !s.total_malformed ? empty("No malformed records in this run")
          : mal === null ? notice("This database has no malformed_records table yet: reload schema/postgres_schema.sql to list them.", "")
          : [mal.length < s.total_malformed ? notice(`This engine counts its malformed records but lists ${mal.length} of ${s.total_malformed}.`, "") : null,
            mal.length ? el("div", { class: "table-wrap" }, el("table", { class: "num" },
              el("thead", {}, el("tr", {}, el("th", { class: "n" }, "record number"), el("th", { class: "n" }, "batch"), el("th", {}, "line as read (escaped)"))),
              el("tbody", {}, mal.map((m) => el("tr", {}, el("td", { class: "n" }, int(m.record_no)), el("td", { class: "n" }, m.batch_id),
                el("td", { class: "path" }, JSON.stringify(m.raw_line))))))) : null]];
    },
  };
  const tabs = [["q1", "Query 1 · Daily traffic"], ["q2", "Query 2 · Top 20 resources"], ["q3", "Query 3 · Hourly errors"],
    ["batches", `Batches (${int(s.num_batches)})`], ["malformed", `Malformed records (${int(s.total_malformed)})`]];
  const pane = el("div", {});
  const tabBar = el("div", { class: "tabs", role: "tablist" }, tabs.map(([k, t]) =>
    el("button", { type: "button", role: "tab", class: k === S.resultsTab ? "on" : "", "data-k": k, onclick: () => show(k) }, t)));
  function show(k) {
    S.resultsTab = k;
    $$("button", tabBar).forEach((b) => b.classList.toggle("on", b.dataset.k === k));
    fill(pane, panes[k]());
  }
  fill(body, summary, el("div", { class: "card" }, tabBar, pane));
  show(S.resultsTab in panes ? S.resultsTab : "q1");
}
function tableOf(rows, cols) {
  return el("div", { class: "table-wrap" }, el("table", { class: "num" },
    el("thead", {}, el("tr", {}, cols.map(([, h, c]) => el("th", { class: c || "" }, h)))),
    el("tbody", {}, rows.map((r) => el("tr", {}, cols.map(([k, , c, f]) => el("td", { class: c || "" }, f ? f(r[k]) : r[k])))))));
}

// ====================================================================== charts (hand-made SVG)
function calendar(dates) {
  const sorted = [...dates].sort();
  const out = [];
  const d = new Date(`${sorted[0]}T00:00:00Z`), last = new Date(`${sorted[sorted.length - 1]}T00:00:00Z`);
  while (d <= last) { out.push(d.toISOString().slice(0, 10)); d.setUTCDate(d.getUTCDate() + 1); }
  return out;
}
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const dayLabel = (iso) => `${MONTHS[+iso.slice(5, 7) - 1]} ${+iso.slice(8, 10)}`;
function niceTicks(v, n = 4) {
  v = Math.max(v, 1e-9);
  const raw = v / n, p = Math.pow(10, Math.floor(Math.log10(raw)));
  const step = [1, 2, 5, 10].find((m) => m * p >= raw) * p;
  return { top: Math.ceil(v / step) * step, step };
}
const kfmt = (v) => (v >= 1000 ? `${+(v / 1000).toFixed(1)}k` : String(+v.toFixed(2)));
function hatchDefs(id) {
  return svg("defs", {}, svg("pattern", { id, width: 4, height: 4, patternUnits: "userSpaceOnUse", patternTransform: "rotate(45)" },
    svg("line", { x1: 0, y1: 0, x2: 0, y2: 4, class: "hatch" })));
}
function dailyChart(rows) {
  const byDay = new Map();
  for (const r of rows) {
    const e = byDay.get(r.log_date) || { total: 0, err: 0 };
    e.total += r.request_count;
    if (r.status_code >= 400 && r.status_code <= 599) e.err += r.request_count;
    byDay.set(r.log_date, e);
  }
  const days = calendar(byDay.keys());
  const W = 900, L = 58, R = 8, T = 10, ih = 165, gap = 26, eh = 58, B = 24, H = T + ih + gap + eh + B, iw = W - L - R;
  const tops = niceTicks(Math.max(...[...byDay.values()].map((v) => v.total)), 4);
  const errs = niceTicks(Math.max(1, ...[...byDay.values()].map((v) => v.err)), 2);
  const y = (v) => T + ih - (v / tops.top) * ih;
  const E0 = T + ih + gap;
  const ye = (v) => E0 + eh - (v / errs.top) * eh;
  const slot = iw / days.length, bw = Math.max(2, slot * 0.72);
  const g = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Requests and errors per day" }, hatchDefs("hatch-d"));
  for (let v = 0; v <= tops.top + 1e-9; v += tops.step) {
    g.append(svg("line", { x1: L, x2: W - R, y1: y(v), y2: y(v), class: v ? "grid" : "axis" }),
      svg("text", { x: L - 6, y: y(v) + 4, class: "tick", "text-anchor": "end" }, kfmt(v)));
  }
  for (let v = 0; v <= errs.top + 1e-9; v += errs.step) {
    g.append(svg("line", { x1: L, x2: W - R, y1: ye(v), y2: ye(v), class: v ? "grid" : "axis" }),
      svg("text", { x: L - 6, y: ye(v) + 4, class: "tick", "text-anchor": "end" }, kfmt(v)));
  }
  g.append(svg("text", { x: L, y: E0 - 7, class: "tick" }, "status 400–599 per day (own scale)"));
  days.forEach((day, i) => {
    const x = L + i * slot + (slot - bw) / 2;
    const e = byDay.get(day);
    if (!e) {
      g.append(svg("rect", { x, y: T, width: bw, height: ih, fill: "url(#hatch-d)" }, svg("title", {}, `${day}: no log lines`)),
        svg("rect", { x, y: E0, width: bw, height: eh, fill: "url(#hatch-d)" }));
    } else {
      const tip = `${day}: ${int(e.total)} requests, ${int(e.err)} with status 400–599 (${pct(e.err / e.total)})`;
      g.append(svg("g", {}, svg("rect", { x, y: y(e.total), width: bw, height: T + ih - y(e.total), class: "bar-total", rx: 1.5 }), svg("title", {}, tip)),
        svg("g", {}, svg("rect", { x, y: ye(e.err), width: bw, height: E0 + eh - ye(e.err), class: "bar-err", rx: 1.5 }), svg("title", {}, tip)));
    }
    if (day.endsWith("-01") || i === 0 || (+day.slice(8) % 7 === 1 && +day.slice(8) < 27 && i > 2)) {
      g.append(svg("text", { x: L + i * slot + slot / 2, y: H - 6, class: "tick", "text-anchor": "middle" }, dayLabel(day)));
    }
  });
  return g;
}
function heatmap(rows) {
  const days = calendar(new Set(rows.map((r) => r.log_date)));
  const rates = rows.map((r) => Number(r.error_rate)).sort((a, b) => a - b);
  const cap = rates[Math.floor(rates.length * 0.97)] || rates[rates.length - 1] || 1;
  const cell = new Map(rows.map((r) => [`${r.log_date}|${r.log_hour}`, r]));
  const W = 900, L = 58, R = 8, T = 6, B = 26, ch = 8.5, H = T + 24 * ch + B, iw = W - L - R, cw = iw / days.length;
  const g = svg("svg", { viewBox: `0 0 ${W} ${H + 26}`, role: "img", "aria-label": "Error rate by date and hour" }, hatchDefs("hatch-h"));
  const shade = (t) => {  // near-white -> red
    t = Math.max(0, Math.min(1, t));
    const a = [244, 246, 249], b = [195, 59, 50];
    return `rgb(${a.map((v, i) => Math.round(v + (b[i] - v) * Math.pow(t, 0.8))).join(",")})`;
  };
  days.forEach((day, i) => {
    const x = L + i * cw;
    let any = false;
    for (let h = 0; h < 24; h++) {
      const r = cell.get(`${day}|${h}`);
      if (!r) continue;
      any = true;
      g.append(svg("rect", { x: x + 0.3, y: T + h * ch + 0.3, width: cw - 0.6, height: ch - 0.6, fill: shade(Number(r.error_rate) / cap) },
        svg("title", {}, `${day} ${String(h).padStart(2, "0")}:00 — error rate ${pct(r.error_rate)} (${int(r.error_request_count)} of ${int(r.total_request_count)}), ${int(r.distinct_error_hosts)} hosts`)));
    }
    if (!any) g.append(svg("rect", { x: x + 0.3, y: T, width: cw - 0.6, height: 24 * ch, fill: "url(#hatch-h)" }, svg("title", {}, `${day}: no log lines`)));
    if (day.endsWith("-01") || i === 0 || (+day.slice(8) % 7 === 1 && +day.slice(8) < 27 && i > 2)) {
      g.append(svg("text", { x: x + cw / 2, y: T + 24 * ch + 16, class: "tick", "text-anchor": "middle" }, dayLabel(day)));
    }
  });
  for (const h of [0, 6, 12, 18, 23]) g.append(svg("text", { x: L - 6, y: T + h * ch + ch - 1, class: "tick", "text-anchor": "end" }, `${String(h).padStart(2, "0")}:00`));
  const ly = H + 6, lx = L;
  for (let k = 0; k <= 20; k++) g.append(svg("rect", { x: lx + k * 9, y: ly, width: 9, height: 8, fill: shade(k / 20) }));
  g.append(svg("text", { x: lx + 21 * 9 + 6, y: ly + 8, class: "tick" }, `error rate 0 → ${pct(cap)} and above (one cell per hour; hover for values)`));
  return g;
}
function runtimeChart(runs) {
  const W = 900, rowH = 34, L = 110, R = 130, T = 6, H = T + runs.length * rowH + 22;
  const ticks = niceTicks(Math.max(...runs.map((r) => Number(r.runtime_seconds) || 0), 1), 5);
  const max = ticks.top;
  const x = (v) => L + (v / max) * (W - L - R);
  const g = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Runtime per pipeline" });
  for (let v = 0; v <= max + 1e-9; v += ticks.step) {
    g.append(svg("line", { x1: x(v), x2: x(v), y1: T, y2: H - 20, class: v ? "grid" : "axis" }),
      svg("text", { x: x(v), y: H - 6, class: "tick", "text-anchor": "middle" }, `${+v.toFixed(2)} s`));
  }
  runs.forEach((r, i) => {
    const yy = T + i * rowH + 6, total = Number(r.runtime_seconds) || 0, fin = Number(r.final_aggregation_seconds) || 0;
    g.append(svg("text", { x: L - 10, y: yy + 15, class: "label", "text-anchor": "end" }, LABEL(r.pipeline_name)),
      svg("rect", { x: L, y: yy, width: Math.max(0, x(total - fin) - L), height: 21, rx: 3, style: `fill: var(--p-${r.pipeline_name})` },
        svg("title", {}, `${LABEL(r.pipeline_name)}: batches ${secs(total - fin)}`)),
      svg("rect", { x: x(total - fin), y: yy, width: Math.max(0, x(total) - x(total - fin)), height: 21, rx: 3, style: `fill: var(--p-${r.pipeline_name}); opacity: .45` },
        svg("title", {}, `final Q1–Q3 step ${secs(fin)}`)),
      svg("text", { x: x(total) + 8, y: yy + 15, class: "value" }, `${total.toFixed(1)} s`));
  });
  return g;
}

// ====================================================================== COMPARE
let compareMode = "latest";
$("#compare-mode").addEventListener("click", (e) => {
  const b = e.target.closest("[data-mode]");
  if (!b) return;
  compareMode = b.dataset.mode;
  $$("#compare-mode button").forEach((x) => x.classList.toggle("on", x === b));
  loadCompare();
});
$("#compare-go").addEventListener("click", () => renderPair());
const QNAMES = { q1_daily_traffic: "Query 1 · Daily traffic", q2_top_resources: "Query 2 · Top 20 resources", q3_hourly_errors: "Query 3 · Hourly errors" };
async function loadCompare() {
  const body = $("#compare-body");
  $("#compare-pair-form").hidden = compareMode !== "pair";
  if (compareMode === "pair") {
    try { await refreshRuns(); } catch (e) { fill(body, notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
    const ok = S.runs.filter((r) => r.status === "SUCCESS");
    const [a, b] = [ok[1], ok[0]];
    for (const [sel, pick] of [["#compare-a", a], ["#compare-b", b]]) {
      fill($(sel), ok.map((r) => el("option", { value: r.run_id, selected: pick && r.run_id === pick.run_id }, runLabel(r))));
    }
    fill(body, ok.length < 2 ? empty("At least two successful runs are needed")
      : el("p", { class: "muted" }, "Pick two runs — for example two engines, or one engine at two batch sizes — and press Compare."));
    return;
  }
  fill(body, el("p", { class: "muted" }, "Loading…"));
  let d;
  try { d = await api("/api/compare"); } catch (e) { fill(body, notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
  if (!d.latest.length) { fill(body, empty("No successful runs stored yet", el("span", {}, "Run each engine once on ", el("a", { href: "#run" }, "Run a pipeline"), ", with the same batch size."))); return; }
  const sizes = new Set(d.latest.map((r) => r.configured_batch_size));
  let banner;
  if (!d.checks.length) banner = el("div", { class: "banner warn" }, el("span", { class: "big" }, "1 engine"),
    `Only ${LABEL(d.latest[0].pipeline_name)} has a successful run on the ${d.scope.startsWith("full") ? "full dataset" : "same input"} so far. ` +
    "Run the other engines on the same input (same batch size) to check that their results are identical.");
  else {
    const identical = d.checks.every((c) => c.checks.every((q) => q.identical));
    banner = identical
      ? el("div", { class: "banner ok" }, el("span", { class: "big" }, "✓ Identical"),
        `All ${d.latest.length} engines stored exactly the same Q1, Q2 and Q3 rows (${d.scope}).`)
      : el("div", { class: "banner bad" }, el("span", { class: "big" }, "Differences"), "At least one engine stored different rows; see the matrix below.");
  }
  const tbl = el("div", { class: "table-wrap", style: "max-height:none" }, el("table", { class: "num" },
    el("thead", {}, el("tr", {}, ["Engine", "Run ID", "Batch size", "Batches", "Avg batch", "Records", "Malformed", "Final step", "Runtime"].map((h, i) => el("th", { class: i >= 2 ? "n" : "" }, h)))),
    el("tbody", {}, d.latest.map((r) => el("tr", { class: "clickable", onclick: () => openRun(r.run_id), title: "Open this run's report" },
      el("td", {}, el("span", { style: "display:inline-flex;gap:7px;align-items:center;font-weight:600" }, swatch(r.pipeline_name), LABEL(r.pipeline_name))),
      el("td", { class: "path" }, r.run_id),
      el("td", { class: "n" }, int(r.configured_batch_size)), el("td", { class: "n" }, int(r.num_batches)),
      el("td", { class: "n" }, num(r.avg_batch_size, 2)), el("td", { class: "n" }, int(r.total_records)),
      el("td", { class: "n" }, int(r.total_malformed)), el("td", { class: "n" }, secs(r.final_aggregation_seconds)),
      el("td", { class: "n" }, el("b", {}, secs(r.runtime_seconds))))))));
  const matrix = d.checks.length ? el("div", { class: "table-wrap", style: "max-height:none" }, el("table", {},
    el("thead", {}, el("tr", {}, el("th", {}, "Query"), d.checks.map((c) => el("th", {}, `${LABEL(c.pipeline)} vs ${LABEL(d.base.pipeline_name)}`)))),
    el("tbody", {}, Object.keys(QNAMES).map((t) => el("tr", {}, el("td", { style: "font-weight:600" }, QNAMES[t]), d.checks.map((c) => {
      const q = c.checks.find((x) => x.table === t);
      return el("td", { class: q.identical ? "ok" : "bad" }, q.identical ? `✓ identical · ${int(q.rows_b)} rows` : `✗ differs · ${int(q.differing_rows)} rows`);
    })))))) : null;
  fill(body,
    banner,
    sizes.size > 1 ? notice(`Batch sizes differ between these runs (${[...sizes].map(int).join(", ")}), so the runtimes are not directly comparable. Run every engine with one batch size.`, "") : null,
    el("div", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, "Runtime"), el("span", { class: "muted" }, "input read → results committed to PostgreSQL")),
      el("div", { class: "figure" }, runtimeChart(d.latest),
        el("div", { class: "caption" }, "Solid: reading and ingesting the batches. Light: the final Q1–Q3 step. Both are inside the measured runtime."))),
    el("div", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, "Latest successful run of each engine"), el("span", { class: "muted" }, "click a row for its report")), tbl),
    matrix ? el("div", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, "Are the stored results identical?")),
      el("p", { class: "note", style: "margin:0 0 12px" }, "Every row of Q1, Q2 (in rank order) and Q3 is compared with the ", el("b", {}, LABEL(d.base.pipeline_name)), " run ",
        el("code", {}, d.base.run_id), ". Runs considered: ", el("b", {}, d.scope), "."), matrix) : null);
}
async function renderPair() {
  const a = $("#compare-a").value, b = $("#compare-b").value, body = $("#compare-body");
  if (!a || !b || a === b) { fill(body, notice("Pick two different runs.", "")); return; }
  fill(body, el("p", { class: "muted" }, "Comparing…"));
  let d;
  try { d = await api(`/api/compare?a=${encodeURIComponent(a)}&b=${encodeURIComponent(b)}`); } catch (e) { fill(body, notice(e.message)); return; }
  const fact = (lab, val, cls = "") => el("div", { class: "fact" }, el("span", { class: "lab" }, lab), el("span", { class: `val ${cls}` }, val));
  const card = (r, tag) => el("div", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, `Run ${tag}`), el("code", {}, r.run_id)),
    el("div", { class: "summary-grid" },
      fact("Engine", [swatch(r.pipeline_name), LABEL(r.pipeline_name)], "text"),
      fact("Batch size", int(r.configured_batch_size)), fact("Batches", int(r.num_batches)), fact("Runtime", secs(r.runtime_seconds), "big")));
  const allSame = d.checks.every((q) => q.identical);
  fill(body,
    allSame ? el("div", { class: "banner ok" }, el("span", { class: "big" }, "✓ Identical"),
      d.a.pipeline_name === d.b.pipeline_name && d.a.configured_batch_size !== d.b.configured_batch_size
        ? `Same results at batch sizes ${int(d.a.configured_batch_size)} and ${int(d.b.configured_batch_size)}: the batch size changes the runtime, not the answers.`
        : "Both runs stored exactly the same Q1, Q2 and Q3 rows.")
      : el("div", { class: "banner bad" }, el("span", { class: "big" }, "Differences"), "If the input files are the same, one of the engines does not follow the rules."),
    el("div", { class: "two-col" }, card(d.a, "A"), card(d.b, "B")),
    el("div", { class: "card" }, el("div", { class: "table-wrap", style: "max-height:none" }, el("table", {},
      el("thead", {}, el("tr", {}, el("th", {}, "Query"), el("th", {}, "Rows A"), el("th", {}, "Rows B"), el("th", {}, "Result"))),
      el("tbody", {}, d.checks.map((q) => el("tr", {}, el("td", { style: "font-weight:600" }, QNAMES[q.table]), el("td", {}, int(q.rows_a)), el("td", {}, int(q.rows_b)),
        el("td", { class: q.identical ? "ok" : "bad" }, q.identical ? "✓ identical" : `✗ differs · ${int(q.differing_rows)} rows`))))))));
}

// ====================================================================== CORRECTNESS
function renderCheckForm() {
  if (S.info) $("#check-bs").textContent = S.info.check_batch_size;
  const box = $("#check-pipelines");
  if (!box.childElementCount) {
    fill(box, PIPES.map((p) => el("label", { class: "chip" }, el("input", { type: "checkbox", value: p, checked: true }), swatch(p), LABEL(p))));
  }
}
$("#check-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const pipelines = $$("#check-pipelines input:checked").map((i) => i.value);
  if (!pipelines.length) return alert("Choose at least one engine.");
  startJob({ kind: "check", pipelines, options: [] });
});
function verdictCard(p, word, cls, detail) {
  return el("div", { class: `verdict ${cls}`, "data-p": p, style: `--c: var(--p-${p})` },
    el("span", { class: "lab" }, swatch(p), LABEL(p)), el("div", { class: "word" }, word), el("div", { class: "detail" }, detail || ""));
}
S.handlers.check = {
  current: null,
  begin(job) {
    $("#check-log").replaceChildren();
    fill($("#check-verdicts"), job.params.pipelines.map((p) => verdictCard(p, "waiting", "wait", "queued")));
    this.current = null;
  },
  line(line) {
    logLine($("#check-log"), line);
    const m = line.match(/^\[ui\] ---- (\w+):/);
    if (m) { this.current = m[1]; this.set(m[1], "running…", "wait", "51 lines through the engine"); }
    if (this.current && /^IDENTICAL:/.test(line)) this.set(this.current, "✓ IDENTICAL", "ok", "Q1, Q2, Q3 match the reference");
    if (this.current && /^DIFFERENT:/.test(line)) this.set(this.current, "✗ DIFFERENT", "bad", "see the command output");
    if (this.current && /RUN FAILED/.test(line)) this.set(this.current, "run failed", "bad", line.replace(/^.*RUN FAILED - /, "").slice(0, 90));
  },
  set(p, word, cls, detail) {
    const old = $(`#check-verdicts [data-p="${p}"]`);
    if (old) old.replaceWith(verdictCard(p, word, cls, detail));
  },
  end(job) {
    const checks = (job.result && job.result.checks) || {};
    for (const [p, r] of Object.entries(checks)) {
      const ok = r.verdict === "IDENTICAL";
      this.set(p, ok ? "✓ IDENTICAL" : r.verdict === "RUN FAILED" ? "run failed" : `✗ ${r.verdict}`, ok ? "ok" : "bad",
        r.records !== null && r.records !== undefined ? `${r.records} lines · ${r.parsed} parsed · ${r.malformed} malformed` : "see the command output");
    }
    if (job.state === "failed") $("#check-verdicts").prepend(notice(job.result.error || "The test failed; see the command output."));
    if (job.state === "failed" || Object.values(checks).some((r) => r.verdict !== "IDENTICAL")) $("#check-log-wrap").open = true;
  },
};

// ====================================================================== DATABASE
const DB_RULES = [
  "A run is registered before its timer starts; its status moves RUNNING → FINALIZED → SUCCESS, or FAILED with the error message.",
  "batches: one row per batch, key (run_id, batch_id); CHECK parsed_count + malformed_count = record_count.",
  "malformed_records: the record number and text of every line that could not be parsed.",
  "Final results are accepted once per run, and only if the batch IDs are 1 … N without gaps and the engine’s totals equal the sum of the batches.",
  "Every Q1/Q2/Q3 row carries pipeline_name, run_id, batch_id (the last batch covered) and executed_at.",
  "The loader recomputes error_rate (must match within 1e-6) and checks Q2’s rank 1 … 20 and the consistency of Q1 with Q3.",
  "v_run_summary: average batch size = total records ÷ number of non-empty batches.",
];
async function loadDatabase() {
  const body = $("#db-body");
  const [dbr, runsr] = await Promise.allSettled([api("/api/db"), refreshRuns()]);
  if (dbr.status !== "fulfilled") { fill(body, notice(`PostgreSQL is not reachable: ${dbr.reason.message}`)); return; }
  const d = dbr.value, runs = runsr.status === "fulfilled" ? runsr.value : [];
  const typeName = (c) => c.data_type === "character varying" ? `varchar(${c.character_maximum_length})`
    : c.data_type === "numeric" ? `numeric(${c.numeric_precision},${c.numeric_scale})`
    : c.data_type.replace("timestamp without time zone", "timestamp");
  const CT = { p: "PRIMARY KEY", f: "FOREIGN KEY", c: "CHECK", u: "UNIQUE" };
  fill(body,
    el("div", { class: "card" },
      el("div", { class: "card-head" }, el("h2", {}, `Stored runs (${runs.length})`), el("span", { class: "muted" }, "click a run for its report")),
      runs.length ? el("div", { class: "table-wrap" }, el("table", { class: "num" },
        el("thead", {}, el("tr", {}, ["Engine", "Status", "Batch size", "Batches", "Records", "Malformed", "Runtime", "Started", "Run ID"].map((h, i) => el("th", { class: i >= 2 && i <= 6 ? "n" : "" }, h)))),
        el("tbody", {}, runs.map((r) => el("tr", { class: "clickable", onclick: () => openRun(r.run_id) },
          el("td", {}, el("span", { style: "display:inline-flex;gap:7px;align-items:center;font-weight:600" }, swatch(r.pipeline_name), LABEL(r.pipeline_name))),
          el("td", {}, statusBadge(r.status)), el("td", { class: "n" }, int(r.configured_batch_size)), el("td", { class: "n" }, int(r.num_batches)),
          el("td", { class: "n" }, int(r.total_records)), el("td", { class: "n" }, int(r.total_malformed)), el("td", { class: "n" }, secs(r.runtime_seconds)),
          el("td", {}, r.started_at), el("td", { class: "path" }, r.run_id))))))
        : empty("No runs stored yet")),
    el("div", { class: "card" },
      el("div", { class: "card-head" }, el("h2", {}, "Tables and views"), el("span", { class: "muted" }, "schema/postgres_schema.sql · written only by db_loader/")),
      el("div", { class: "obj-grid" }, d.objects.map((o) => el("div", { class: "obj" },
        el("div", { class: "name" }, o.name), el("div", { class: "cnt" }, int(o.row_count)), el("div", { class: "kind" }, o.type === "VIEW" ? "view · rows" : "table · rows")))),
      el("h3", { class: "mini-title", style: "margin-top:18px" }, "What the schema and the loader enforce"),
      el("ul", { class: "ticks" }, DB_RULES.map((r) => el("li", {}, r))),
      el("h3", { class: "mini-title", style: "margin-top:18px" }, "Columns and constraints"),
      d.objects.map((o) => {
        const cols = d.columns.filter((c) => c.table_name === o.name);
        const cons = d.constraints.filter((c) => c.table_name === o.name);
        return el("details", { class: "schema-table" },
          el("summary", {}, el("code", {}, o.name), el("span", { class: "muted", style: "font-weight:400" }, `${o.type === "VIEW" ? "view" : "table"} · ${cols.length} columns · ${int(o.row_count)} rows`)),
          el("div", { class: "inner" },
            el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, "Column"), el("th", {}, "Type"), el("th", {}, "Nullable"))),
              el("tbody", {}, cols.map((c) => el("tr", {}, el("td", { class: "code" }, c.column_name), el("td", {}, typeName(c)), el("td", {}, c.is_nullable === "YES" ? "yes" : ""))))),
            cons.length ? el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, "Constraint"), el("th", {}, "Definition"))),
              el("tbody", {}, cons.map((c) => el("tr", {}, el("td", {}, CT[c.type] || c.type), el("td", { class: "constraint" }, c.definition)))))
              : el("p", { class: "muted" }, "No constraints (view).")));
      })));
}
$("#db-refresh").addEventListener("click", loadDatabase);

// ====================================================================== SYSTEM
async function loadEnv(force = false) {
  const body = $("#env-body");
  fill(body, el("p", { class: "muted" }, "Checking…"));
  try { await ensureEnv(force); }
  catch (e) { fill(body, notice(`Could not check the environment: ${e.message}`)); return; }
  const group = (title, items, color) => {
    const ok = items.every((i) => i.ok);
    return el("div", { class: "card", style: color ? `border-top:4px solid ${color}` : "" },
      el("div", { class: "card-head" }, el("h2", {}, title), badge(ok ? "ready" : "not ready", ok ? "ok" : "bad")),
      items.map((i) => el("div", { class: "env-item" },
        el("span", { class: `mk ${i.ok ? "ok" : "bad"}` }, i.ok ? "✓" : "✗"), el("span", { class: "nm" }, i.name),
        el("span", { class: "dt" }, i.detail), i.hint ? el("span", { class: "ht" }, i.hint) : null)));
  };
  fill(body, group("Shared: Python, dataset, PostgreSQL", S.env.shared),
    el("div", { class: "env-grid" }, PIPES.map((p) => group(LABEL(p), S.env.pipelines[p], `var(--p-${p})`))));
  if (S.page === "run") drawEnginePick();
}
$("#env-refresh").addEventListener("click", () => loadEnv(true));

// ====================================================================== start
if (store("batch-size")) $("#run-bs").value = store("batch-size");
(async function init() {
  try {
    S.info = await api("/api/info");
    fill($("#foot"), el("div", {}, "Machine ", el("b", {}, S.info.host)), el("div", {}, "Commit ", el("b", {}, S.info.commit)));
  } catch (e) { $("#foot").textContent = `server not reachable: ${e.message}`; }
  showPage(location.hash.slice(1) || "overview");
  try {
    const job = await api("/api/jobs/current");  // running, or the last one (replayed after a reload)
    if (job && (job.state === "running" || job.kind !== "verify")) attach(job);
  } catch { /* nothing running */ }
})();
