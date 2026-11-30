/* NASA log ETL demo console. Plain JS, no libraries, works offline. */
"use strict";

// ====================================================================== helpers
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const SVGNS = "http://www.w3.org/2000/svg";

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") node.className = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat()) {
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
const int = (n) => (n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US"));
const secs = (s, d = 1) => (s === null || s === undefined ? "–" : `${Number(s).toFixed(d)} s`);
const num = (n, d) => (n === null || n === undefined ? "–" : Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }));
const pct = (r) => `${(r * 100).toFixed(2)}%`;
const PIPE_LABEL = { mapreduce: "MapReduce", pig: "Pig", hive: "Hive", mongodb: "MongoDB" };
const swatch = (p) => el("span", { class: "swatch", style: `background: var(--p-${p})` });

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
function notice(text, cls = "err") { return el("div", { class: `notice ${cls}` }, text); }
function store(key, value) {
  try { if (value === undefined) return JSON.parse(localStorage.getItem(key)); localStorage.setItem(key, JSON.stringify(value)); }
  catch { return undefined; }
}

// ====================================================================== state
const S = {
  member: String(store("member") || "1"),
  info: null,
  env: null,
  runs: [],
  job: null,           // current job summary
  source: null,        // EventSource
  handlers: {},        // per job kind
  tab: "setup",
};

// ====================================================================== demo guides
const GUIDES = {
  1: { pipeline: "mapreduce", role: "MapReduce pipeline and the reporting module.", steps: [
    { id: "setup", tab: "setup", auto: "setup-ok:mapreduce", text: "Setup: Java, Hadoop and PostgreSQL are found on this machine." },
    { id: "check", tab: "check", auto: "check-ok:mapreduce", text: "Correctness: run the 51 test lines through MapReduce. Expect IDENTICAL." },
    { id: "run", tab: "run", auto: "run-ok:mapreduce", text: "Run MapReduce on the full dataset at the team's batch size. Point out batch IDs from 1, the per-batch counts, then the final Q1–Q3 jobs." },
    { id: "results", tab: "results", auto: "results:mapreduce", tag: "Reporting", text: "Reporting module: runtime, number of batches, average batch size, then Q1, Q2, Q3 — each result carries pipeline, run id, batch id and time." },
    { id: "terminal", tag: "Reporting", text: "The same report from the terminal:", code: "python report.py --pipeline mapreduce" },
    { id: "compare", tab: "compare", auto: "compare", text: "Compare: MapReduce against the other pipelines — identical results, different runtimes." },
  ] },
  2: { pipeline: "pig", role: "Apache Pig pipeline, orchestrator and batching.", steps: [
    { id: "setup", tab: "setup", auto: "setup-ok:pig", text: "Setup: Java, Pig and PostgreSQL are found on this machine." },
    { id: "check", tab: "check", auto: "check-ok:pig", text: "Correctness: run the 51 test lines through Pig. Expect IDENTICAL." },
    { id: "run", tab: "run", auto: "run-ok:pig", tag: "Orchestrator", text: "Run Pig on the full dataset. Explain: raw file read as-is, cut into batches from ID 1, timer from first read until the results are committed." },
    { id: "batch2", tab: "run", auto: "run-2bs:pig", tag: "Batching", text: "Run Pig again with a different batch size." },
    { id: "pair", tab: "compare", auto: "pair-batching", tag: "Batching", text: "Compare → Two runs: pick both Pig runs. Same results at both batch sizes, different runtime." },
    { id: "results", tab: "results", auto: "results:pig", text: "Results: walk through the Pig run's report." },
  ] },
  3: { pipeline: "hive", role: "Apache Hive pipeline, database schema and loader.", steps: [
    { id: "setup", tab: "setup", auto: "setup-ok:hive", text: "Setup: the nasa-hive container (or beeline) and PostgreSQL are found." },
    { id: "check", tab: "check", auto: "check-ok:hive", text: "Correctness: run the 51 test lines through Hive. Expect IDENTICAL." },
    { id: "run", tab: "run", auto: "run-ok:hive", text: "Run Hive on the full dataset at the team's batch size." },
    { id: "database", tab: "database", auto: "database", tag: "Database", text: "Database: the tables, keys and CHECK constraints; what the loader refuses (gaps in batch IDs, totals that do not add up)." },
    { id: "results", tab: "results", auto: "results:hive", tag: "Loader", text: "Results: every row of Q1–Q3 stored with pipeline, run id, batch id and time by the one shared loader." },
  ] },
  4: { pipeline: "mongodb", role: "MongoDB pipeline, parsing rules and cross-pipeline equivalence.", steps: [
    { id: "setup", tab: "setup", auto: "setup-ok:mongodb", text: "Setup: MongoDB server, pymongo and PostgreSQL are found." },
    { id: "check", tab: "check", auto: "check-ok:mongodb", text: "Correctness: run the 51 test lines through MongoDB. Expect IDENTICAL." },
    { id: "check4", tab: "check", auto: "check-ok-all", tag: "Equivalence", text: "Tick all four pipelines and run the check again: every engine follows the same rules." },
    { id: "run", tab: "run", auto: "run-ok:mongodb", text: "Run MongoDB on the full dataset at the team's batch size." },
    { id: "verify", tab: "results", auto: "verify-ok", tag: "Equivalence", text: "On the MongoDB run, use “Check against reference”: identical to tools/reference.py." },
    { id: "compare", tab: "compare", auto: "compare-all", tag: "Equivalence", text: "Compare: latest run of all four pipelines — Q1, Q2, Q3 identical; runtimes side by side for the report." },
  ] },
};
const guide = () => GUIDES[S.member];
const guideKey = () => `guide-done-${S.member}`;
function doneSet() { return new Set(store(guideKey()) || []); }

function renderGuide() {
  const g = guide();
  $("#guide-role").textContent = g.role;
  const done = doneSet();
  const ol = $("#guide-steps");
  ol.replaceChildren(...g.steps.map((s) => {
    const li = el("li", { class: `${done.has(s.id) ? "done" : ""} ${s.tag ? "extra" : ""}` },
      s.tag ? el("span", { class: "tag" }, s.tag) : null,
      el("span", { class: "step-text" }, s.text, s.code ? [" ", el("code", {}, s.code)] : null),
      s.tab ? el("div", {}, el("a", { class: "step-go", href: `#${s.tab}` }, `Open ${s.tab} →`)) : null);
    li.title = "Click the number to tick or untick";
    li.addEventListener("click", (e) => {
      if (e.target.closest("a")) return;
      const rect = li.getBoundingClientRect();
      if (e.clientX - rect.left > 26) return;  // only the number circle toggles
      const d = doneSet();
      d.has(s.id) ? d.delete(s.id) : d.add(s.id);
      store(guideKey(), [...d]);
      renderGuide();
    });
    return li;
  }));
}
function emit(event) {
  for (const [member, g] of Object.entries(GUIDES)) {
    const hit = g.steps.filter((s) => s.auto === event);
    if (!hit.length) continue;
    const key = `guide-done-${member}`;
    const d = new Set(store(key) || []);
    hit.forEach((s) => d.add(s.id));
    store(key, [...d]);
  }
  renderGuide();
}

// ====================================================================== tabs
function showTab(name) {
  if (!$(`#tab-${name}`)) name = "setup";
  S.tab = name;
  $$(".tab").forEach((t) => (t.hidden = t.id !== `tab-${name}`));
  $$("#tabs a").forEach((a) => a.classList.toggle("on", a.dataset.tab === name));
  ({ setup: loadEnv, results: loadResults, compare: loadCompare, database: loadDatabase, run: renderRunForm, check: renderCheckForm }[name] || (() => {}))();
}
window.addEventListener("hashchange", () => showTab(location.hash.slice(1)));

// ====================================================================== setup
async function loadEnv(force = false) {
  const body = $("#env-body");
  if (S.env && !force) return renderEnv();
  body.replaceChildren(el("p", { class: "muted" }, "Checking…"));
  try { S.env = await api("/api/env"); renderEnv(); renderRunForm(); }
  catch (e) { body.replaceChildren(notice(`Could not check the environment: ${e.message}`)); }
}
const envOk = (p) => S.env && S.env.shared.every((i) => i.ok) && S.env.pipelines[p].every((i) => i.ok);
function envTable(items) {
  return el("table", {}, el("tbody", {}, items.map((i) => el("tr", {},
    el("td", { style: "width:62px" }, el("span", { class: `mark ${i.ok ? "ok" : "bad"}` }, i.ok ? "FOUND" : "MISSING")),
    el("td", { style: "width:210px" }, i.name),
    el("td", { class: "detail" }, i.detail),
    el("td", { class: "hint" }, i.hint || "")))));
}
function renderEnv() {
  const mine = guide().pipeline;
  const group = (title, items, ok) => el("div", { class: "env-group" },
    el("h3", {}, el("span", { class: `mark ${ok ? "ok" : "bad"}` }, ok ? "READY" : "NOT READY"), title), envTable(items));
  const others = S.env ? Object.keys(S.env.pipelines).filter((p) => p !== mine) : [];
  $("#env-body").replaceChildren(
    group("Shared: Python, dataset, PostgreSQL", S.env.shared, S.env.shared.every((i) => i.ok)),
    group(`Your pipeline: ${PIPE_LABEL[mine]}`, S.env.pipelines[mine], S.env.pipelines[mine].every((i) => i.ok)),
    el("details", { class: "others" }, el("summary", {}, "Other pipelines on this machine"),
      others.map((p) => group(PIPE_LABEL[p], S.env.pipelines[p], S.env.pipelines[p].every((i) => i.ok)))));
  for (const p of Object.keys(S.env.pipelines)) if (envOk(p)) emit(`setup-ok:${p}`);
}

// ====================================================================== jobs (shared)
function setBusy(job) {
  S.job = job;
  const running = !!job && job.state === "running";
  const ind = $("#job-indicator");
  ind.hidden = !running;
  ind.textContent = running ? `Running: ${job.title}` : "";
  $$("[data-stop]").forEach((b) => (b.hidden = !running));
  ["#run-start", "#check-start"].forEach((s) => ($(s).disabled = running));
  $$("[data-needs-idle]").forEach((b) => (b.disabled = running));
}
async function startJob(body) {
  try {
    const job = await api("/api/jobs", { method: "POST", body });
    attach(job, true);
    return job;
  } catch (e) {
    alert(e.message);
    return null;
  }
}
function attach(job, fresh) {
  if (S.source) S.source.close();
  setBusy(job);
  const h = S.handlers[job.kind];
  h.begin(job, fresh);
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
  src.onerror = () => { /* the browser reconnects by itself; replay is idempotent per begin() */ };
}
document.addEventListener("click", async (e) => {
  if (!e.target.matches("[data-stop]") || !S.job) return;
  e.target.disabled = true;
  try { await api(`/api/jobs/${S.job.id}/stop`, { method: "POST", body: {} }); } catch (err) { alert(err.message); }
  e.target.disabled = false;
});
function logLine(pre, line) {
  const cls = line.startsWith("$ ") ? "cmd" : /FAILED|Error|error:|Traceback|DIFFERENT/.test(line) ? "err"
    : /RUN COMPLETED|IDENTICAL|RUNTIME/.test(line) ? "hi" : null;
  pre.append(el("span", { class: cls }, line + "\n"));
  if (pre.childNodes.length > 4000) pre.firstChild.remove();
  pre.scrollTop = pre.scrollHeight;
}

// ====================================================================== correctness check
function renderCheckForm() {
  if (S.info) $("#check-bs").textContent = S.info.check_batch_size;
  const box = $("#check-pipelines");
  if (!box.childElementCount) {
    box.replaceChildren(...["mapreduce", "pig", "hive", "mongodb"].map((p) =>
      el("label", {}, el("input", { type: "checkbox", value: p, checked: p === guide().pipeline }), swatch(p), PIPE_LABEL[p])));
  }
}
function syncCheckDefault() {
  $$("#check-pipelines input").forEach((i) => (i.checked = i.value === guide().pipeline));
}
$("#check-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const pipelines = $$("#check-pipelines input:checked").map((i) => i.value);
  if (!pipelines.length) return alert("Choose at least one pipeline.");
  startJob({ kind: "check", pipelines, options: optionLines() });
});
function verdictCard(p, word, cls, detail) {
  return el("div", { class: `verdict ${cls}`, "data-p": p },
    el("span", { class: "lab" }, PIPE_LABEL[p]), el("div", { class: "word" }, word), el("div", { class: "detail" }, detail || ""));
}
S.handlers.check = {
  current: null,
  begin(job) {
    $("#check-log").replaceChildren();
    $("#check-verdicts").replaceChildren(...job.params.pipelines.map((p) => verdictCard(p, "waiting", "wait", "")));
    this.current = null;
  },
  line(line) {
    logLine($("#check-log"), line);
    const m = line.match(/^\[ui\] ---- (\w+):/);
    if (m) { this.current = m[1]; this.set(m[1], "running", "wait", "51 lines, dry run"); }
    if (this.current && /^IDENTICAL:/.test(line)) this.set(this.current, "IDENTICAL", "ok", "Q1, Q2, Q3 match the reference");
    if (this.current && /^DIFFERENT:/.test(line)) this.set(this.current, "DIFFERENT", "bad", "see command output");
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
      this.set(p, r.verdict === "RUN FAILED" ? "run failed" : r.verdict, ok ? "ok" : "bad",
        r.records !== null && r.records !== undefined ? `${r.records} lines · ${r.parsed} parsed · ${r.malformed} malformed` : "see command output");
      if (ok) emit(`check-ok:${p}`);
    }
    const all = ["mapreduce", "pig", "hive", "mongodb"];
    if (all.every((p) => checks[p] && checks[p].verdict === "IDENTICAL")) emit("check-ok-all");
    if (job.state === "failed") $("#check-verdicts").prepend(notice(job.result.error || "The check failed; see the command output."));
    if (job.state === "failed" || Object.values(checks).some((r) => r.verdict !== "IDENTICAL")) $("#check-log-wrap").open = true;
  },
};

// ====================================================================== run
function optionLines() { return $("#run-opts").value.split("\n").map((s) => s.trim()).filter(Boolean); }
function renderRunForm() {
  const box = $("#run-pipelines");
  const current = (box.querySelector("input:checked") || {}).value || guide().pipeline;
  box.replaceChildren(...["mapreduce", "pig", "hive", "mongodb"].map((p) => {
    let state = "checking…", cls = "";
    if (S.env) {
      const missing = [...S.env.pipelines[p], ...S.env.shared].filter((i) => !i.ok).map((i) => i.name);
      state = missing.length ? `missing: ${missing.join(", ")}` : "ready";
      cls = missing.length ? "bad" : "ok";
    }
    return el("label", { class: "pipe" },
      el("input", { type: "radio", name: "pipeline", value: p, checked: p === current }),
      el("span", {}, swatch(p), PIPE_LABEL[p]),
      el("span", { class: `pipe-state ${cls}` }, state));
  }));
  updateCommand();
}
function runParams() {
  return {
    kind: "run",
    pipeline: ($("#run-pipelines input:checked") || {}).value || guide().pipeline,
    batch_size: parseInt($("#run-bs").value, 10),
    input: $("#run-input").value,
    dry_run: $("#run-dry").checked,
    options: optionLines(),
  };
}
function updateCommand() {
  const p = runParams();
  const inputs = { full: "", jul: " -i data/NASA_access_log_Jul95.gz", aug: " -i data/NASA_access_log_Aug95.gz", vectors: " -i work/ui/test_vectors.log" }[p.input];
  $("#run-cmd").textContent = `python orchestrator.py -p ${p.pipeline} -b ${p.batch_size || "?"}${inputs}${p.dry_run ? " --dry-run" : ""}` +
    p.options.map((o) => ` --opt ${o}`).join("");
}
$("#run-form").addEventListener("input", updateCommand);
$("#run-form").addEventListener("change", updateCommand);
$("#bs-presets").addEventListener("click", (e) => {
  if (!e.target.dataset.bs) return;
  $("#run-bs").value = e.target.dataset.bs;
  store("batch-size", e.target.dataset.bs);
  updateCommand();
});
$("#run-bs").addEventListener("change", () => store("batch-size", $("#run-bs").value));
$("#run-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const p = runParams();
  if (!(p.batch_size > 0)) return alert("Enter a batch size.");
  startJob(p);
});

S.handlers.run = {
  begin(job) {
    this.job = job;
    this.batches = 0; this.records = 0; this.malformed = 0; this.summary = {};
    this.failed = null;
    $("#run-live").hidden = false;
    $("#run-log").replaceChildren();
    $("#run-batches tbody").replaceChildren();
    $("#run-outcome").replaceChildren();
    $("#run-title").textContent = job.title;
    this.phase("Starting the engine (not timed)");
    $("#run-bar").className = "progress-bar";
    $("#run-bar").style.width = "0";
    this.progress();
    clearInterval(this.timer);
    this.timer = setInterval(() => this.clock(), 200);
    this.clock();
  },
  clock(end) {
    const t = ((end || Date.now() / 1000) - this.job.started);
    $("#run-clock").textContent = `${t.toFixed(1)} s`;
  },
  phase(text) { $("#run-phase").textContent = text; },
  progress() {
    const exp = this.job.params.expected_records;
    const share = exp ? Math.min(1, this.records / exp) : 0;
    $("#run-bar").style.width = `${(share * 100).toFixed(1)}%`;
    $("#run-progress-label").textContent =
      `${int(this.records)} of ~${int(exp)} records ingested · ${this.batches} batch${this.batches === 1 ? "" : "es"} · ${int(this.malformed)} malformed`;
  },
  line(line) {
    logLine($("#run-log"), line);
    let m;
    if ((m = line.match(/\[orchestrator\] batch\s+(\d+):\s+(\d+) records,\s+(\d+) malformed,\s+([\d.]+)s/))) {
      this.batches = +m[1]; this.records += +m[2]; this.malformed += +m[3];
      this.phase(`Ingesting batch ${m[1]}`);
      const tr = el("tr", {}, el("td", { class: "n" }, m[1]), el("td", { class: "n" }, int(m[2])),
        el("td", { class: "n" }, int(m[3])), el("td", { class: "n" }, Number(m[4]).toFixed(2)));
      const tb = $("#run-batches tbody"); tb.append(tr);
      tb.parentElement.parentElement.scrollTop = 1e9;
      this.progress();
    } else if (/running final aggregation/.test(line)) {
      this.phase("Final aggregation: Q1, Q2, Q3 over all batches");
      $("#run-bar").classList.add("final");
    } else if (/RUN COMPLETED/.test(line)) {
      this.phase("Completed");
    } else if ((m = line.match(/RUN FAILED - (.*)$/))) {
      this.failed = m[1]; this.phase("Failed");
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
    const ok = job.state === "done";
    if (!ok) {
      this.phase(job.state === "stopped" ? "Stopped" : "Failed");
      $("#run-outcome").replaceChildren(el("div", { class: "outcome bad" },
        el("h3", {}, job.state === "stopped" ? "Run stopped" : "Run failed"),
        el("p", { class: "mono" }, this.failed || r.error || `exit code ${r.exit_code}`),
        el("p", { class: "muted" }, "The full output is on the right. The run is recorded as FAILED in PostgreSQL.")));
      return;
    }
    $("#run-bar").className = "progress-bar"; $("#run-bar").style.width = "100%";
    const s = this.summary;
    const fact = (lab, val, note, big) => el("div", { class: "fact" }, el("span", { class: "lab" }, lab),
      el("span", { class: `val ${big ? "big" : ""}` }, val), note ? el("span", { class: "note" }, note) : null);
    const box = el("div", { class: "outcome" },
      el("h3", {}, `${PIPE_LABEL[job.params.pipeline]} run completed${job.params.dry_run ? " (dry run, not stored)" : ", stored in PostgreSQL"}`),
      el("div", { class: "facts" },
        fact("Runtime", secs(s.runtime, 2), "input read → results committed", true),
        fact("Final step", secs(s.final, 2), "Q1–Q3 over all batches"),
        fact("Batches", int(s.batches), `size ${int(s.bs)}, average ${num(s.avg, 2)}`),
        fact("Records", int(s.records), `${int(s.parsed)} parsed`),
        fact("Malformed", int(s.malformed)),
        fact("Result rows", s.rows ? `${s.rows[0]} · ${s.rows[1]} · ${s.rows[2]}` : "–", "Q1 · Q2 · Q3")),
      el("p", { class: "meta" }, "Run id ", el("b", {}, r.run_id || "–")),
      el("div", { class: "actions" },
        !job.params.dry_run ? el("button", { class: "primary", type: "button", onclick: () => openRun(r.run_id) }, "Open in Results") : null,
        r.final_results ? el("button", { type: "button", "data-needs-idle": true, onclick: () => startVerify(r.run_id, box) }, "Check against reference") : null),
      el("div", { class: "verify-slot" }));
    $("#run-outcome").replaceChildren(box);
    if (!job.params.dry_run) {
      emit(`run-ok:${job.params.pipeline}`);
      refreshRuns().then(() => {
        const sizes = new Set(S.runs.filter((x) => x.pipeline_name === job.params.pipeline && x.status === "SUCCESS").map((x) => x.configured_batch_size));
        if (sizes.size >= 2) emit(`run-2bs:${job.params.pipeline}`);
      });
    }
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
    this.pre = el("pre", { class: "log", style: "height:140px" });
    verifyBox.replaceChildren(el("div", { class: "verdict wait" }, el("span", { class: "lab" }, "Reference check"),
      el("div", { class: "word" }, "running"), el("div", { class: "detail" }, "tools/reference.py --compare")), this.pre);
  },
  line(line) { logLine(this.pre, line); },
  end(job) {
    const v = (job.result && job.result.verdict) || (job.state === "failed" ? "ERROR" : "?");
    const ok = v === "IDENTICAL";
    verifyBox.firstChild.replaceWith(el("div", { class: `verdict ${ok ? "ok" : "bad"}` }, el("span", { class: "lab" }, "Reference check"),
      el("div", { class: "word" }, v), el("div", { class: "detail" }, ok ? "every Q1/Q2/Q3 row matches tools/reference.py" : (job.result.error || "see output"))));
    if (ok) emit("verify-ok");
  },
};

// ====================================================================== results
async function refreshRuns() {
  try { S.runs = await api("/api/runs"); } catch (e) { S.runs = []; throw e; }
  return S.runs;
}
function runLabel(r) {
  return `${PIPE_LABEL[r.pipeline_name]} · batch ${int(r.configured_batch_size)} · ${r.runtime_seconds !== null ? secs(r.runtime_seconds) : r.status} · ${r.started_at}${r.status !== "SUCCESS" ? ` · ${r.status}` : ""}`;
}
function openRun(runId) {
  store("results-run", runId);
  location.hash = "#results";
  if (S.tab === "results") loadResults(true);
}
async function loadResults(force) {
  const sel = $("#results-run");
  const body = $("#results-body");
  try { await refreshRuns(); }
  catch (e) { body.replaceChildren(notice(`PostgreSQL is not reachable: ${e.message}`)); sel.replaceChildren(); return; }
  if (!S.runs.length) { sel.replaceChildren(); body.replaceChildren(el("p", { class: "empty" }, "No runs stored yet. Start one on the Run tab (without “dry run”).")); return; }
  const wanted = store("results-run");
  const mine = S.runs.find((r) => r.pipeline_name === guide().pipeline && r.status === "SUCCESS");
  const pick = S.runs.some((r) => r.run_id === wanted) ? wanted : (mine || S.runs[0]).run_id;
  sel.replaceChildren(...S.runs.map((r) => el("option", { value: r.run_id, selected: r.run_id === pick }, runLabel(r))));
  if (force || body.dataset.run !== pick) renderRun(pick);
}
$("#results-run").addEventListener("change", (e) => { store("results-run", e.target.value); renderRun(e.target.value); });
$("#results-refresh").addEventListener("click", () => loadResults(true));

async function renderRun(runId) {
  const body = $("#results-body");
  body.dataset.run = runId;
  body.replaceChildren(el("p", { class: "muted" }, "Loading…"));
  let d;
  try { d = await api(`/api/runs/${encodeURIComponent(runId)}`); }
  catch (e) { body.replaceChildren(notice(e.message)); return; }
  const s = d.summary;
  const fact = (lab, val, note, big, cls) => el("div", { class: "fact" }, el("span", { class: "lab" }, lab),
    el("span", { class: `val ${big ? "big" : ""} ${cls || ""}` }, val), note ? el("span", { class: "note" }, note) : null);
  const header = el("div", {},
    el("div", { class: "facts" },
      fact("Pipeline", [swatch(s.pipeline_name), PIPE_LABEL[s.pipeline_name]]),
      fact("Status", s.status, null, false, `status-${s.status}`),
      fact("Runtime", secs(s.runtime_seconds, 3), "input read → results committed", true),
      fact("Final query step", secs(s.final_aggregation_seconds, 3), "part of the runtime"),
      fact("Batch size", int(s.configured_batch_size), "configured"),
      fact("Batches", int(s.num_batches), s.num_batches ? `IDs 1 … ${s.num_batches}` : null),
      fact("Average batch size", num(s.avg_batch_size, 2), "records ÷ non-empty batches"),
      fact("Records", int(s.total_records)),
      fact("Parsed", int(s.total_parsed)),
      fact("Malformed", int(s.total_malformed), "counted, not dropped")),
    el("p", { class: "meta" }, "Run id ", el("b", {}, s.run_id), " · started ", el("b", {}, s.started_at || "–"),
      " · results committed ", el("b", {}, s.finalized_at || "–"),
      " · input ", el("b", {}, (s.input_files || "").split(",").map((f) => f.split(/[\\/]/).pop()).join(", "))),
    s.error_message ? notice(s.error_message) : null,
    el("div", { class: "actions" },
      el("button", { type: "button", "data-needs-idle": true, disabled: S.job && S.job.state === "running",
        onclick: (e) => startVerify(s.run_id, e.target.closest("div").parentElement) }, "Check against reference"),
      el("span", { class: "muted" }, "compares this run’s output with tools/reference.py (same input files)")),
    el("div", { class: "verify-slot", style: "margin-top:10px" }));

  const batches = el("div", { class: "query" },
    el("div", { class: "query-head" }, el("h3", {}, "Batches")),
    el("div", { class: "scroll short" }, el("table", { class: "num" },
      el("thead", {}, el("tr", {}, ["Batch ID", "Records", "Parsed", "Malformed", "Seconds", "Executed at"].map((h, i) => el("th", { class: i < 5 ? "n" : "" }, h)))),
      el("tbody", {}, d.batches.map((b) => el("tr", {},
        el("td", { class: "n" }, b.batch_id), el("td", { class: "n" }, int(b.record_count)), el("td", { class: "n" }, int(b.parsed_count)),
        el("td", { class: "n" }, int(b.malformed_count)), el("td", { class: "n" }, num(b.batch_runtime_seconds, 3)), el("td", {}, b.executed_at)))))));

  const mal = d.malformed_records;
  const malformed = el("div", { class: "query" },
    el("div", { class: "query-head" }, el("h3", {}, `Malformed records (${int(s.total_malformed)})`)),
    el("p", { class: "meta" }, "Lines that do not match the shared log-line regex: counted, kept out of Q1–Q3, never dropped silently."),
    !s.total_malformed ? el("p", { class: "muted" }, "None in this run.")
      : mal === null ? el("p", { class: "muted" }, "This database has no malformed_records table — reload schema/postgres_schema.sql to list them.")
      : el("div", {},
        mal.length < s.total_malformed ? notice(`This pipeline counts malformed records but lists ${mal.length} of ${s.total_malformed} (it does not report which ones).`, "") : null,
        mal.length ? el("div", { class: "scroll short" }, el("table", { class: "num" },
          el("thead", {}, el("tr", {}, el("th", { class: "n" }, "Record no"), el("th", { class: "n" }, "Batch"), el("th", {}, "Line as read (escaped)"))),
          el("tbody", {}, mal.map((m) => el("tr", {}, el("td", { class: "n" }, int(m.record_no)), el("td", { class: "n" }, m.batch_id),
            el("td", { class: "path" }, JSON.stringify(m.raw_line))))))) : null));

  const metaLine = (q) => q.meta ? el("p", { class: "meta" }, "Pipeline ", el("b", {}, q.meta.pipeline_name), " · run id ", el("b", {}, runId),
    " · batch id ", el("b", {}, q.meta.batch_id), ` (covers batches 1–${q.meta.batch_id})`, " · executed at ", el("b", {}, q.meta.executed_at),
    " · rows ", el("b", {}, int(q.rows.length))) : el("p", { class: "meta" }, "No rows stored for this query.");

  const q1 = d.q1_daily_traffic, q2 = d.q2_top_resources, q3 = d.q3_hourly_errors;
  const q1sec = el("div", { class: "query" },
    el("div", { class: "query-head" }, el("h3", {}, "Query 1 · Daily traffic summary"),
      el("span", { class: "legend" }, el("span", {}, el("i", { style: "background:var(--bar)" }), "all requests"), el("span", {}, el("i", { style: "background:var(--red)" }), "status 400–599"))),
    metaLine(q1),
    q1.rows.length ? el("div", { class: "figure" }, dailyChart(q1.rows),
      el("div", { class: "caption" }, "Requests per day. Hatched days have no log lines in the dataset.")) : null,
    tableOf(q1.rows, [["log_date", "Date"], ["status_code", "Status", "n"], ["request_count", "Requests", "n", int], ["total_bytes", "Bytes", "n", int]]));
  const maxReq = Math.max(1, ...q2.rows.map((r) => r.request_count));
  const q2sec = el("div", { class: "query" },
    el("div", { class: "query-head" }, el("h3", {}, "Query 2 · Top 20 requested resources")),
    metaLine(q2),
    el("div", { class: "scroll" }, el("table", { class: "num" },
      el("thead", {}, el("tr", {}, el("th", { class: "n" }, "Rank"), el("th", {}, "Resource path"), el("th", { class: "n" }, "Requests"),
        el("th", { class: "n" }, "Bytes"), el("th", { class: "n" }, "Distinct hosts"))),
      el("tbody", {}, q2.rows.map((r) => el("tr", {},
        el("td", { class: "n" }, r.rank_no), el("td", { class: "path" }, r.resource_path),
        el("td", { class: "n bar-cell" }, el("span", { class: "b", style: `width:${(100 * r.request_count / maxReq).toFixed(1)}%` }), el("span", {}, int(r.request_count))),
        el("td", { class: "n" }, int(r.total_bytes)), el("td", { class: "n" }, int(r.distinct_host_count))))))));
  const q3sec = el("div", { class: "query" },
    el("div", { class: "query-head" }, el("h3", {}, "Query 3 · Hourly error analysis")),
    metaLine(q3),
    q3.rows.length ? el("div", { class: "figure" }, heatmap(q3.rows)) : null,
    tableOf(q3.rows, [["log_date", "Date"], ["log_hour", "Hour", "n"], ["error_request_count", "Errors", "n", int],
      ["total_request_count", "Requests", "n", int], ["error_rate", "Error rate", "n", (v) => Number(v).toFixed(6)], ["distinct_error_hosts", "Error hosts", "n", int]]));

  body.replaceChildren(header, batches, malformed, q1sec, q2sec, q3sec);
  if (s.status === "SUCCESS") emit(`results:${s.pipeline_name}`);
}
function tableOf(rows, cols) {
  return el("div", { class: "scroll" }, el("table", { class: "num" },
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
/** Round axis: steps of 1, 2 or 5 × 10^k, about n of them. Returns { top, step }. */
function niceTicks(v, n = 4) {
  v = Math.max(v, 1e-9);
  const raw = v / n, p = Math.pow(10, Math.floor(Math.log10(raw)));
  const step = [1, 2, 5, 10].find((m) => m * p >= raw) * p;
  return { top: Math.ceil(v / step) * step, step };
}
const kfmt = (v) => (v >= 1000 ? `${+(v / 1000).toFixed(1)}k` : String(+v.toFixed(2)));
/** replaceChildren that skips null/false instead of printing "null" */
function fill(node, ...kids) { node.replaceChildren(...kids.flat().filter((k) => k !== null && k !== undefined && k !== false)); }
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
  // two panels sharing the x axis: all requests (top) and status 400-599 on its own scale
  // (errors are under 1% of the traffic, so on one scale they would be invisible)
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
      g.append(svg("g", {}, svg("rect", { x, y: y(e.total), width: bw, height: T + ih - y(e.total), class: "bar-total" }), svg("title", {}, tip)),
        svg("g", {}, svg("rect", { x, y: ye(e.err), width: bw, height: E0 + eh - ye(e.err), class: "bar-err" }), svg("title", {}, tip)));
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
  const shade = (t) => {  // paper (#fbfaf6) → red (#a3271b)
    t = Math.max(0, Math.min(1, t));
    const a = [251, 250, 246], b = [163, 39, 27];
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
  g.append(svg("text", { x: lx + 21 * 9 + 6, y: ly + 8, class: "tick" }, `error rate 0 → ${pct(cap)} and above (hour cells; hover for values)`));
  return g;
}
function runtimeChart(runs) {
  const W = 900, rowH = 30, L = 110, R = 120, T = 6, H = T + runs.length * rowH + 22;
  const ticks = niceTicks(Math.max(...runs.map((r) => Number(r.runtime_seconds) || 0), 1), 5);
  const max = ticks.top;
  const x = (v) => L + (v / max) * (W - L - R);
  const g = svg("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Runtime per pipeline" });
  for (let v = 0; v <= max + 1e-9; v += ticks.step) {
    g.append(svg("line", { x1: x(v), x2: x(v), y1: T, y2: H - 20, class: v ? "grid" : "axis" }),
      svg("text", { x: x(v), y: H - 6, class: "tick", "text-anchor": "middle" }, `${+v.toFixed(2)} s`));
  }
  runs.forEach((r, i) => {
    const yy = T + i * rowH + 5, total = Number(r.runtime_seconds) || 0, fin = Number(r.final_aggregation_seconds) || 0;
    g.append(svg("text", { x: L - 10, y: yy + 14, class: "label", "text-anchor": "end" }, PIPE_LABEL[r.pipeline_name]),
      svg("rect", { x: L, y: yy, width: x(total - fin) - L, height: 19, style: `fill: var(--p-${r.pipeline_name})` },
        svg("title", {}, `${PIPE_LABEL[r.pipeline_name]}: batches ${secs(total - fin)}`)),
      svg("rect", { x: x(total - fin), y: yy, width: x(total) - x(total - fin), height: 19, style: `fill: var(--p-${r.pipeline_name}); opacity: .45` },
        svg("title", {}, `final Q1–Q3 step ${secs(fin)}`)),
      svg("text", { x: x(total) + 8, y: yy + 14, class: "value" }, `${total.toFixed(1)} s`));
  });
  return g;
}

// ====================================================================== compare
let compareMode = "latest";
$("#compare-mode").addEventListener("click", (e) => {
  if (!e.target.dataset.mode) return;
  compareMode = e.target.dataset.mode;
  $$("#compare-mode button").forEach((b) => b.classList.toggle("on", b === e.target));
  loadCompare();
});
$("#compare-go").addEventListener("click", () => renderPair());
const QNAMES = { q1_daily_traffic: "Q1 · Daily traffic", q2_top_resources: "Q2 · Top 20 resources", q3_hourly_errors: "Q3 · Hourly errors" };
async function loadCompare() {
  const body = $("#compare-body");
  $("#compare-pair-form").hidden = compareMode !== "pair";
  if (compareMode === "pair") {
    try { await refreshRuns(); } catch (e) { body.replaceChildren(notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
    const ok = S.runs.filter((r) => r.status === "SUCCESS");
    const mine = ok.filter((r) => r.pipeline_name === guide().pipeline);
    const [a, b] = mine.length >= 2 ? [mine[1], mine[0]] : [ok[1], ok[0]];
    for (const [sel, pick] of [["#compare-a", a], ["#compare-b", b]]) {
      $(sel).replaceChildren(...ok.map((r) => el("option", { value: r.run_id, selected: pick && r.run_id === pick.run_id }, runLabel(r))));
    }
    body.replaceChildren(ok.length < 2 ? el("p", { class: "empty" }, "At least two successful runs are needed.") :
      el("p", { class: "muted" }, "Pick two runs — for example the same pipeline at two batch sizes — and press Compare."));
    return;
  }
  body.replaceChildren(el("p", { class: "muted" }, "Loading…"));
  let d;
  try { d = await api("/api/compare"); } catch (e) { body.replaceChildren(notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
  if (!d.latest.length) { body.replaceChildren(el("p", { class: "empty" }, "No successful runs stored yet.")); return; }
  const sizes = new Set(d.latest.map((r) => r.configured_batch_size));
  const head = ["Pipeline", "Run id", "Batch size", "Batches", "Avg batch", "Records", "Malformed", "Final step", "Runtime"];
  const tbl = el("table", { class: "num" },
    el("thead", {}, el("tr", {}, head.map((h, i) => el("th", { class: i >= 2 ? "n" : "" }, h)))),
    el("tbody", {}, d.latest.map((r) => el("tr", {},
      el("td", {}, swatch(r.pipeline_name), PIPE_LABEL[r.pipeline_name]), el("td", { class: "path" }, r.run_id),
      el("td", { class: "n" }, int(r.configured_batch_size)), el("td", { class: "n" }, int(r.num_batches)),
      el("td", { class: "n" }, num(r.avg_batch_size, 2)), el("td", { class: "n" }, int(r.total_records)),
      el("td", { class: "n" }, int(r.total_malformed)), el("td", { class: "n" }, secs(r.final_aggregation_seconds)),
      el("td", { class: "n" }, el("b", {}, secs(r.runtime_seconds)))))));
  let identical = null;
  if (d.checks.length) {
    identical = d.checks.every((c) => c.checks.every((q) => q.identical));
    const matrix = el("table", {},
      el("thead", {}, el("tr", {}, el("th", {}, "Query"), d.checks.map((c) => el("th", {}, `${PIPE_LABEL[c.pipeline]} vs ${PIPE_LABEL[d.base.pipeline_name]}`)))),
      el("tbody", {}, Object.keys(QNAMES).map((t) => el("tr", {}, el("td", {}, QNAMES[t]), d.checks.map((c) => {
        const q = c.checks.find((x) => x.table === t);
        return el("td", { class: q.identical ? "ok" : "bad" }, q.identical ? `identical · ${int(q.rows_b)} rows` : `differs · ${int(q.differing_rows)} rows`);
      })))));
    fill(body,
      sizes.size > 1 ? notice("Batch sizes differ between these runs, so the runtimes are not directly comparable. Re-run with one batch size for the benchmark.", "") : null,
      el("h3", {}, "Runtime"), el("div", { class: "figure runtime-chart" }, runtimeChart(d.latest),
        el("div", { class: "caption" }, "Solid: reading and ingesting the batches. Light: final Q1–Q3 step. Both are inside the measured runtime.")),
      tbl,
      el("h3", { style: "margin-top:26px" }, "Are the stored results identical?"),
      el("p", { class: "meta" }, "Every row of Q1, Q2 (in rank order) and Q3 compared with the ", el("b", {}, PIPE_LABEL[d.base.pipeline_name]), " run ", el("b", {}, d.base.run_id),
        ". Runs considered: ", el("b", {}, d.scope), "."),
      matrix);
  } else {
    body.replaceChildren(el("h3", {}, "Runtime"), el("div", { class: "figure runtime-chart" }, runtimeChart(d.latest)), tbl,
      el("p", { class: "empty" }, "Only one pipeline has a successful run so far; the identical-results check needs two."));
  }
  emit("compare");
  if (identical && d.latest.length === 4) emit("compare-all");
}
async function renderPair() {
  const a = $("#compare-a").value, b = $("#compare-b").value, body = $("#compare-body");
  if (!a || !b || a === b) { body.replaceChildren(notice("Pick two different runs.", "")); return; }
  body.replaceChildren(el("p", { class: "muted" }, "Comparing…"));
  let d;
  try { d = await api(`/api/compare?a=${encodeURIComponent(a)}&b=${encodeURIComponent(b)}`); } catch (e) { body.replaceChildren(notice(e.message)); return; }
  const card = (r, tag) => el("div", {}, el("h3", {}, `Run ${tag}`),
    el("div", { class: "facts" },
      el("div", { class: "fact" }, el("span", { class: "lab" }, "Pipeline"), el("span", { class: "val" }, swatch(r.pipeline_name), PIPE_LABEL[r.pipeline_name])),
      el("div", { class: "fact" }, el("span", { class: "lab" }, "Batch size"), el("span", { class: "val" }, int(r.configured_batch_size))),
      el("div", { class: "fact" }, el("span", { class: "lab" }, "Batches"), el("span", { class: "val" }, int(r.num_batches))),
      el("div", { class: "fact" }, el("span", { class: "lab" }, "Runtime"), el("span", { class: "val big" }, secs(r.runtime_seconds)))),
    el("p", { class: "meta" }, el("b", {}, r.run_id)));
  const allSame = d.checks.every((q) => q.identical);
  body.replaceChildren(el("div", { class: "two-col" }, card(d.a, "A"), card(d.b, "B")),
    el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, "Query"), el("th", {}, "Rows A"), el("th", {}, "Rows B"), el("th", {}, "Result"))),
      el("tbody", {}, d.checks.map((q) => el("tr", {}, el("td", {}, QNAMES[q.table]), el("td", {}, int(q.rows_a)), el("td", {}, int(q.rows_b)),
        el("td", { class: q.identical ? "ok" : "bad" }, q.identical ? "identical" : `differs · ${int(q.differing_rows)} rows`))))),
    el("p", { class: "lede", style: "margin-top:14px" }, allSame
      ? (d.a.pipeline_name === d.b.pipeline_name && d.a.configured_batch_size !== d.b.configured_batch_size
        ? `Same results at batch sizes ${int(d.a.configured_batch_size)} and ${int(d.b.configured_batch_size)}: the batch size changes the runtime, not the answers.`
        : "Both runs stored exactly the same Q1, Q2 and Q3 rows.")
      : "The runs differ. If the input files are the same, one of the pipelines does not follow the rules."));
  emit("compare-pair");
  if (allSame && d.a.pipeline_name === d.b.pipeline_name && d.a.configured_batch_size !== d.b.configured_batch_size) emit("pair-batching");
}

// ====================================================================== database
const DB_RULES = [
  "Every run is registered before the timer starts. Status moves RUNNING → FINALIZED → SUCCESS, or FAILED with the error message.",
  "batches: one row per batch, key (run_id, batch_id); CHECK parsed_count + malformed_count = record_count.",
  "Final results are accepted once per run, and only if the batch IDs are 1 … N without gaps and the engine’s totals equal the sum of the batches.",
  "Every Q1/Q2/Q3 row carries pipeline_name, run_id, batch_id (the last batch covered) and executed_at.",
  "error_rate is recomputed by the loader and must match within 1e-6; Q2 rank_no must equal the position 1 … 20.",
  "v_run_summary: average batch size = total records ÷ number of non-empty batches.",
];
async function loadDatabase() {
  const body = $("#db-body");
  let d;
  try { d = await api("/api/db"); } catch (e) { body.replaceChildren(notice(`PostgreSQL is not reachable: ${e.message}`)); return; }
  const typeName = (c) => c.data_type === "character varying" ? `varchar(${c.character_maximum_length})`
    : c.data_type === "numeric" ? `numeric(${c.numeric_precision},${c.numeric_scale})`
    : c.data_type.replace("timestamp without time zone", "timestamp");
  const CT = { p: "PRIMARY KEY", f: "FOREIGN KEY", c: "CHECK", u: "UNIQUE" };
  body.replaceChildren(
    el("div", { class: "db-cols" },
      el("div", {}, el("h3", {}, "Objects"), el("table", { class: "num db-objects" },
        el("thead", {}, el("tr", {}, el("th", {}, "Name"), el("th", {}, "Kind"), el("th", { class: "n" }, "Rows"))),
        el("tbody", {}, d.objects.map((o) => el("tr", {}, el("td", { class: "name" }, o.name),
          el("td", {}, o.type === "VIEW" ? "view" : "table"), el("td", { class: "n" }, int(o.row_count))))))),
      el("div", {}, el("h3", {}, "What the schema and the loader enforce"), el("ul", { class: "rules" }, DB_RULES.map((r) => el("li", {}, r))))),
    d.objects.map((o) => {
      const cols = d.columns.filter((c) => c.table_name === o.name);
      const cons = d.constraints.filter((c) => c.table_name === o.name);
      return el("div", { class: "db-table query" },
        el("h3", {}, el("code", {}, o.name), " ", el("span", { class: "muted" }, o.type === "VIEW" ? "view" : `${int(o.row_count)} rows`)),
        el("div", { class: "db-cols" },
          el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, "Column"), el("th", {}, "Type"), el("th", {}, "Null"))),
            el("tbody", {}, cols.map((c) => el("tr", {}, el("td", { class: "path" }, c.column_name), el("td", {}, typeName(c)), el("td", {}, c.is_nullable === "YES" ? "yes" : ""))))),
          cons.length ? el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, "Constraint"), el("th", {}, "Definition"))),
            el("tbody", {}, cons.map((c) => el("tr", {}, el("td", {}, CT[c.type] || c.type), el("td", { class: "constraint" }, c.definition)))))
            : el("p", { class: "muted" }, "No constraints (view).")));
    }));
  emit("database");
}
$("#db-refresh").addEventListener("click", loadDatabase);
$("#env-refresh").addEventListener("click", () => loadEnv(true));

// ====================================================================== start
$("#member").value = S.member;
$("#member").addEventListener("change", (e) => {
  S.member = e.target.value;
  store("member", S.member);
  renderGuide();
  syncCheckDefault();
  renderRunForm();
  if (S.env) renderEnv();
});
$("#guide-reset").addEventListener("click", () => { store(guideKey(), []); renderGuide(); });
if (store("batch-size")) $("#run-bs").value = store("batch-size");

(async function init() {
  renderGuide();
  renderCheckForm();
  try {
    S.info = await api("/api/info");
    $("#foot").replaceChildren(el("span", {}, `machine ${S.info.host}`), el("span", {}, `repo ${S.info.repo}`), el("span", {}, `commit ${S.info.commit}`));
    renderCheckForm();
  } catch (e) { $("#foot").textContent = `server not reachable: ${e.message}`; }
  showTab(location.hash.slice(1) || "setup");
  loadEnv();
  try {
    const job = await api("/api/jobs/current");  // running, or the last one (replayed after a reload)
    if (job && (job.state === "running" || job.kind !== "verify")) attach(job, false);
  } catch { /* nothing running */ }
})();
