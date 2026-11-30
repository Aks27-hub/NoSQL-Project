"""
Demo console for the NASA log ETL: a small local web UI that every member runs on their
own machine to demonstrate their pipeline.

    python ui/server.py                 # opens http://127.0.0.1:8765 in the browser
    python ui/server.py --port 9000 --no-browser

It starts exactly the same commands as the terminal (orchestrator.py, tools/reference.py)
and reads the results from the same PostgreSQL tables as report.py. It does not parse
logs or compute any query result itself.

Standard library only. The Results / Compare / Database pages need psycopg2 (already in
requirements.txt) and the usual NASA_DB_* variables. Start it from a terminal in which your
pipeline already works (JAVA_HOME, HADOOP_HOME, PIG_HOME, Docker, MongoDB ...), because the
pipeline processes inherit this server's environment.
"""
from __future__ import annotations

import argparse
import datetime as dt
import decimal
import glob
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

REPO = Path(__file__).resolve().parents[1]
STATIC = Path(__file__).resolve().parent / "static"
UI_WORK = REPO / "work" / "ui"
PY = sys.executable
PIPELINES = ("mapreduce", "pig", "hive", "mongodb")
EXPECTED_RECORDS = {"full": 3_461_613, "jul": 1_891_715, "aug": 1_569_898, "vectors": 51}
CHECK_BATCH_SIZE = 20
OPT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=[^\r\n]*$")
RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
STATIC_FILES = {"index.html": "text/html", "style.css": "text/css", "app.js": "text/javascript"}

sys.path.insert(0, str(REPO))
os.environ.setdefault("PGCONNECT_TIMEOUT", "3")  # a stopped PostgreSQL must not hang a page


# ======================================================================= small helpers
def _cmd(argv: list[str], timeout: float = 8) -> tuple[int, str]:
    try:
        r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, errors="replace")
        return r.returncode, (r.stdout + r.stderr).strip()
    except (OSError, subprocess.TimeoutExpired) as e:
        return -1, str(e)


def _which(env_home: str, sub: str, name: str) -> str | None:
    home = os.environ.get(env_home)
    if home and os.path.isfile(os.path.join(home, sub, name)):
        return os.path.join(home, sub, name)
    return shutil.which(name)


def _item(name: str, ok: bool, detail: str, hint: str = "") -> dict:
    return {"name": name, "ok": bool(ok), "detail": detail, "hint": "" if ok else hint}


def default_inputs() -> list[str]:
    from orchestrator import find_default_inputs
    return find_default_inputs(str(REPO))


def vectors_file() -> Path:
    """common/test_vectors.json as a log file (one line per vector), for the correctness check."""
    UI_WORK.mkdir(parents=True, exist_ok=True)
    path = UI_WORK / "test_vectors.log"
    with open(REPO / "common" / "test_vectors.json", encoding="ascii") as fh:
        vectors = json.load(fh)["vectors"]
    data = "".join(v["line"] + "\n" for v in vectors).encode("latin-1")
    if not path.exists() or path.read_bytes() != data:
        path.write_bytes(data)
    return path


def resolve_inputs(choice: str) -> list[str]:
    if choice == "vectors":
        return [str(vectors_file())]
    found = default_inputs()
    if len(found) != 2:
        raise ValueError("dataset not found: put NASA_access_log_Jul95(.gz) and "
                         "NASA_access_log_Aug95(.gz) in data/")
    return {"full": found, "jul": found[:1], "aug": found[1:]}[choice]


# ======================================================================= environment checks
def _java() -> dict:
    java = _which("JAVA_HOME", "bin", "java")
    if not java:
        return _item("Java", False, "not found", "install a JDK (8-17) and set JAVA_HOME")
    rc, out = _cmd([java, "-version"])
    first = out.splitlines()[0] if out else ""
    return _item("Java", rc == 0, first or java, "set JAVA_HOME to a JDK 8-17")


def check_environment() -> dict:
    from orchestrator import is_available
    shared = [_item("Python", sys.version_info >= (3, 9), f"{platform.python_version()}  ({PY})",
                    "Python 3.9 or newer")]
    found = default_inputs()
    shared.append(_item("Dataset in data/", len(found) == 2,
                        ", ".join(os.path.basename(f) for f in found) or "not found",
                        "download NASA_access_log_Jul95.gz and NASA_access_log_Aug95.gz into data/"))
    shared.append(_db_item())

    java = _java()
    per: dict[str, list[dict]] = {p: [] for p in PIPELINES}
    for p in PIPELINES:
        per[p].append(_item("Pipeline code", is_available(p), f"pipelines/{p}/runner.py",
                            "git pull: the runner is missing"))

    hadoop = _which("HADOOP_HOME", "bin", "hadoop")
    per["mapreduce"] += [java, _item("Hadoop", bool(hadoop), hadoop or "not found",
                                     "set HADOOP_HOME (Hadoop 3.x tarball)")]
    home = os.environ.get("HADOOP_HOME") or (str(Path(hadoop).resolve().parents[1]) if hadoop else "")
    jars = glob.glob(os.path.join(home, "share", "hadoop", "tools", "lib", "hadoop-streaming-*.jar")) if home else []
    per["mapreduce"].append(_item("Hadoop Streaming jar", bool(jars),
                                  os.path.basename(jars[0]) if jars else "not found",
                                  "expected in $HADOOP_HOME/share/hadoop/tools/lib"))

    pig = _which("PIG_HOME", "bin", "pig")
    per["pig"] += [java, _item("Apache Pig", bool(pig), pig or "not found", "set PIG_HOME (Pig 0.17/0.18)")]

    docker = shutil.which("docker")
    beeline = _which("HIVE_HOME", "bin", "beeline")
    if beeline:
        per["hive"].append(_item("Hive (beeline)", True, beeline))
    else:
        rc, out = _cmd([docker, "ps", "--filter", "name=^nasa-hive$", "--format", "{{.Status}}"]) if docker else (-1, "")
        per["hive"].append(_item("Hive container nasa-hive", rc == 0 and out.startswith("Up"),
                                 out or ("docker not found" if not docker else "not running"),
                                 "docker start nasa-hive  (setup: see pipelines/hive/runner.py)"))

    try:
        import pymongo  # noqa: F401
        uri = os.getenv("NASA_MONGO_URI", "mongodb://localhost:27017")
        try:
            from pymongo import MongoClient
            client = MongoClient(uri, serverSelectionTimeoutMS=1500)
            version = client.server_info().get("version", "?")
            client.close()
            per["mongodb"].append(_item("MongoDB server", True, f"{uri}  (version {version})"))
        except Exception as e:  # noqa: BLE001
            per["mongodb"].append(_item("MongoDB server", False, f"{uri}: {type(e).__name__}",
                                        "start mongod, or set NASA_MONGO_URI"))
    except ImportError:
        per["mongodb"].append(_item("pymongo", False, "not installed", "pip install pymongo"))
    return {"shared": shared, "pipelines": per}


def _db_item() -> dict:
    target = (f"{os.getenv('NASA_DB_USER', 'nasa')}@{os.getenv('NASA_DB_HOST', 'localhost')}:"
              f"{os.getenv('NASA_DB_PORT', '5432')}/{os.getenv('NASA_DB_NAME', 'nasa_etl')}")
    try:
        conn = db()
    except ImportError:
        return _item("PostgreSQL", False, "psycopg2 not installed", "pip install -r requirements.txt")
    except Exception as e:  # noqa: BLE001
        return _item("PostgreSQL", False, f"{target}: {str(e).strip().splitlines()[0][:120]}",
                     "start PostgreSQL; check NASA_DB_* variables")
    try:
        cur = conn.cursor()
        cur.execute("SELECT to_regclass('public.runs') IS NOT NULL, to_regclass('public.v_run_summary') IS NOT NULL")
        ok = all(cur.fetchone())
        return _item("PostgreSQL", ok, target + ("  (schema loaded)" if ok else "  (schema missing)"),
                     "psql -U nasa -d nasa_etl -f schema/postgres_schema.sql")
    finally:
        conn.close()


# ======================================================================= database reads
def db():
    from db_loader.loader import _connect
    return _connect()


def _jsonable(v):
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() and abs(v) < 2 ** 53 and v.as_tuple().exponent >= 0 else float(v)
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, dt.date):
        return v.isoformat()
    return v


def rows(cur, sql: str, params=()) -> list[dict]:
    cur.execute(sql, params)
    names = [d[0] for d in cur.description]
    return [{n: _jsonable(v) for n, v in zip(names, r)} for r in cur.fetchall()]


QUERY_TABLES = {
    "q1_daily_traffic": (["log_date", "status_code", "request_count", "total_bytes"], "log_date, status_code"),
    "q2_top_resources": (["rank_no", "resource_path", "request_count", "total_bytes", "distinct_host_count"],
                         "rank_no"),
    "q3_hourly_errors": (["log_date", "log_hour", "error_request_count", "total_request_count", "error_rate",
                          "distinct_error_hosts"], "log_date, log_hour"),
}
RUN_LIST_SQL = ("SELECT s.*, r.input_files, r.error_message FROM v_run_summary s JOIN runs r USING (run_id) ")


def list_runs() -> list[dict]:
    conn = db()
    try:
        return rows(conn.cursor(), RUN_LIST_SQL + "ORDER BY s.started_at DESC")
    finally:
        conn.close()


def run_detail(run_id: str) -> dict:
    conn = db()
    try:
        cur = conn.cursor()
        summary = rows(cur, RUN_LIST_SQL + "WHERE run_id = %s", (run_id,))
        if not summary:
            raise KeyError(run_id)
        out = {"summary": summary[0],
               "batches": rows(cur, "SELECT batch_id, record_count, parsed_count, malformed_count, "
                                    "batch_runtime_seconds, executed_at FROM batches WHERE run_id = %s "
                                    "ORDER BY batch_id", (run_id,))}
        # WHICH records were malformed (table added with the malformed-records feature; None if
        # this database was created from an older schema)
        cur.execute("SELECT to_regclass('public.malformed_records') IS NOT NULL")
        out["malformed_records"] = rows(
            cur, "SELECT record_no, batch_id, raw_line FROM malformed_records WHERE run_id = %s "
                 "ORDER BY record_no LIMIT 500", (run_id,)) if cur.fetchone()[0] else None
        for table, (cols, order) in QUERY_TABLES.items():
            meta = rows(cur, f"SELECT pipeline_name, batch_id, executed_at FROM {table} WHERE run_id = %s LIMIT 1",
                        (run_id,))
            out[table] = {"meta": meta[0] if meta else None,
                          "rows": rows(cur, f"SELECT {', '.join(cols)} FROM {table} WHERE run_id = %s "
                                            f"ORDER BY {order}", (run_id,))}
        return out
    finally:
        conn.close()


def _query_rows(cur, table: str, run_id: str) -> list[tuple]:
    cols, order = QUERY_TABLES[table]
    cur.execute(f"SELECT {', '.join(cols)} FROM {table} WHERE run_id = %s ORDER BY {order}", (run_id,))
    return [tuple(_jsonable(v) for v in r) for r in cur.fetchall()]


def _check_pair(cur, base: str, other: str) -> list[dict]:
    out = []
    for table in QUERY_TABLES:
        a, b = _query_rows(cur, table, base), _query_rows(cur, table, other)
        out.append({"table": table, "rows_a": len(a), "rows_b": len(b), "identical": a == b,
                    "differing_rows": len(set(a) ^ set(b)) if a != b else 0})
    return out


def compare(a: str | None, b: str | None) -> dict:
    conn = db()
    try:
        cur = conn.cursor()
        if a and b:
            runs = {r["run_id"]: r for r in rows(cur, RUN_LIST_SQL + "WHERE run_id IN (%s, %s)", (a, b))}
            if a not in runs or b not in runs:
                raise KeyError(a if a not in runs else b)
            return {"mode": "pair", "a": runs[a], "b": runs[b], "checks": _check_pair(cur, a, b)}
        # latest successful run of each pipeline. Runs on different inputs cannot be compared, so if
        # any run covers the full dataset, only full-dataset runs are considered.
        ok = rows(cur, RUN_LIST_SQL + "WHERE s.status = 'SUCCESS' ORDER BY s.finished_at DESC")
        full = [r for r in ok if r["total_records"] == EXPECTED_RECORDS["full"]]
        pool = full or ok
        latest = []
        for r in pool:
            if r["pipeline_name"] not in {x["pipeline_name"] for x in latest}:
                latest.append(r)
        latest.sort(key=lambda r: PIPELINES.index(r["pipeline_name"]))
        checks = []
        if latest:
            base = latest[0]["run_id"]
            for r in latest[1:]:
                checks.append({"pipeline": r["pipeline_name"], "run_id": r["run_id"],
                               "checks": _check_pair(cur, base, r["run_id"])})
        return {"mode": "latest", "latest": latest, "base": latest[0] if latest else None, "checks": checks,
                "scope": "full dataset (3,461,613 records)" if full else "all successful runs"}
    finally:
        conn.close()


def database_overview() -> dict:
    conn = db()
    try:
        cur = conn.cursor()
        objects = rows(cur, "SELECT table_name AS name, table_type AS type FROM information_schema.tables "
                            "WHERE table_schema = 'public' ORDER BY table_type, table_name")
        order = ["runs", "batches", "q1_daily_traffic", "q2_top_resources", "q3_hourly_errors", "v_run_summary"]
        objects.sort(key=lambda o: order.index(o["name"]) if o["name"] in order else 99)
        from psycopg2 import sql  # type: ignore
        for o in objects:
            cur.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(sql.Identifier(o["name"])))
            o["row_count"] = cur.fetchone()[0]
        columns = rows(cur, "SELECT table_name, column_name, data_type, is_nullable, character_maximum_length, "
                            "numeric_precision, numeric_scale FROM information_schema.columns "
                            "WHERE table_schema = 'public' ORDER BY table_name, ordinal_position")
        constraints = rows(cur, "SELECT conrelid::regclass::text AS table_name, conname AS name, contype AS type, "
                                "pg_get_constraintdef(oid) AS definition FROM pg_constraint "
                                "WHERE connamespace = 'public'::regnamespace ORDER BY 1, contype DESC, conname")
        return {"objects": objects, "columns": columns, "constraints": constraints}
    finally:
        conn.close()


def info() -> dict:
    rc, commit = _cmd(["git", "-C", str(REPO), "log", "-1", "--format=%h %s (%an, %ad)", "--date=short"])
    return {"host": socket.gethostname(), "repo": str(REPO), "python": PY,
            "commit": commit if rc == 0 else "not a git checkout",
            "pipelines": list(PIPELINES), "expected_records": EXPECTED_RECORDS,
            "check_batch_size": CHECK_BATCH_SIZE}


# ======================================================================= background jobs
class Job:
    """One background task (a run, a correctness check, a reference check). Output lines are
    kept so the page can reconnect (or reload) and replay them."""

    def __init__(self, kind: str, title: str, params: dict):
        self.id = uuid.uuid4().hex[:10]
        self.kind, self.title, self.params = kind, title, params
        self.lines: list[str] = []
        self.state = "running"          # running | done | failed | stopped
        self.result: dict = {}
        self.started = time.time()
        self.finished: float | None = None
        self.proc: subprocess.Popen | None = None
        self.stop_requested = False
        self.cond = threading.Condition()

    def log(self, line: str) -> None:
        with self.cond:
            self.lines.append(line.rstrip("\n"))
            self.cond.notify_all()

    def finish(self, state: str, **result) -> None:
        with self.cond:
            self.state, self.finished = state, time.time()
            self.result.update(result)
            self.cond.notify_all()

    def summary(self) -> dict:
        return {"id": self.id, "kind": self.kind, "title": self.title, "params": self.params,
                "state": self.state, "result": self.result, "started": self.started,
                "finished": self.finished, "lines": len(self.lines)}

    def run(self, argv: list[str]) -> tuple[int, str]:
        """Run one command, streaming its output into the job log. Returns (exit code, output)."""
        shown = " ".join(("python" if a == PY else (f'"{a}"' if " " in a else a)) for a in argv)
        self.log(f"$ {shown}")
        env = dict(os.environ, PYTHONUNBUFFERED="1")
        kwargs = {"start_new_session": True} if os.name == "posix" else {
            "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}  # type: ignore[attr-defined]
        self.proc = subprocess.Popen(argv, cwd=REPO, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL, text=True, errors="replace", bufsize=1, **kwargs)
        captured = []
        for line in self.proc.stdout:  # type: ignore[union-attr]
            captured.append(line)
            self.log(line)
        rc = self.proc.wait()
        self.proc = None
        return rc, "".join(captured)

    def stop(self) -> None:
        """Ctrl-C the whole process group: the orchestrator then marks the run FAILED and
        the runner cleans up its staging (pig/java/hadoop children stop too)."""
        self.stop_requested = True
        p = self.proc
        if not p:
            return
        try:
            if os.name == "posix":
                os.killpg(p.pid, signal.SIGINT)
            else:
                p.send_signal(signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
        except OSError:
            pass

        def hard_kill():
            time.sleep(20)
            if self.proc is p and p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGKILL) if os.name == "posix" else p.kill()
                except OSError:
                    pass
        threading.Thread(target=hard_kill, daemon=True).start()


class Jobs:
    def __init__(self):
        self.lock = threading.Lock()
        self.current: Job | None = None
        self.all: dict[str, Job] = {}

    def start(self, job: Job, target) -> Job:
        with self.lock:
            if self.current and self.current.state == "running":
                raise RuntimeError(f"busy: '{self.current.title}' is still running")
            self.current = job
            self.all[job.id] = job

        def body():
            try:
                target(job)
            except Exception as e:  # noqa: BLE001
                job.log(f"[ui] error: {type(e).__name__}: {e}")
                job.finish("failed", error=str(e))
            else:
                if job.state == "running":
                    job.finish("stopped" if job.stop_requested else "done")
        threading.Thread(target=body, daemon=True).start()
        return job


JOBS = Jobs()


def _run_id_from(text: str) -> str | None:
    m = re.search(r"run id\s*:\s*(\S+)", text) or re.search(r"\| run id: (\S+)", text)
    return m.group(1) if m else None


def orchestrator_argv(pipeline: str, batch_size: int, inputs: list[str], dry_run: bool,
                      options: list[str], work_dir: Path | None = None) -> list[str]:
    argv = [PY, "-u", "orchestrator.py", "-p", pipeline, "-b", str(batch_size), "-i", *inputs]
    if dry_run:
        argv.append("--dry-run")
    if work_dir:
        argv += ["--work-dir", str(work_dir)]
    for o in options:
        argv += ["--opt", o]
    return argv


def job_run(job: Job) -> None:
    p = job.params
    inputs = resolve_inputs(p["input"])
    rc, out = job.run(orchestrator_argv(p["pipeline"], p["batch_size"], inputs, p["dry_run"], p["options"]))
    run_id = _run_id_from(out)
    final = REPO / "work" / run_id / "final_results.json" if run_id else None
    ok = rc == 0 and "RUN COMPLETED" in out
    job.finish("done" if ok else ("stopped" if job.stop_requested else "failed"), exit_code=rc, run_id=run_id,
               final_results=str(final) if final and final.exists() else None,
               stored=ok and not p["dry_run"])


RULE_FILES = ("common/access_line.regex", "common/request.regex", "common/parser.py")


def reference_path(inputs: list[str]) -> Path:
    """Where the reference results for exactly these input files are cached (work/ui/).
    The key includes the parsing rules themselves, so a changed regex or parser never
    reuses a reference computed with the old rules."""
    h = hashlib.sha1("|".join(f"{os.path.abspath(f)}:{os.path.getsize(f)}" for f in inputs).encode())
    for name in RULE_FILES:
        h.update((REPO / name).read_bytes())
    key = h.hexdigest()[:12]
    UI_WORK.mkdir(parents=True, exist_ok=True)
    return UI_WORK / f"reference_{key}.json"


def _reference_for(inputs: list[str], job: Job) -> Path:
    """tools/reference.py output for exactly these input files (computed once, then cached)."""
    ref = reference_path(inputs)
    if not ref.exists():
        job.log("[ui] computing the reference results for these input files (plain Python, once)")
        rc, _ = job.run([PY, "-u", "tools/reference.py", "-i", *inputs, "-o", str(ref)])
        if rc != 0 or not ref.exists():
            raise RuntimeError("tools/reference.py failed")
    return ref


def _verdict(out: str) -> str:
    return "IDENTICAL" if re.search(r"^IDENTICAL:", out, re.M) else (
        "DIFFERENT" if re.search(r"^DIFFERENT:", out, re.M) else "ERROR")


def job_check(job: Job) -> None:
    """Correctness check: the 51 test vectors through each chosen pipeline (dry run), compared
    with tools/reference.py row by row."""
    vec = vectors_file()
    ref = _reference_for([str(vec)], job)
    results = {}
    for pipeline in job.params["pipelines"]:
        if job.stop_requested:
            break
        job.log(f"[ui] ---- {pipeline}: 51 test lines, batch size {CHECK_BATCH_SIZE}, dry run")
        rc, out = job.run(orchestrator_argv(pipeline, CHECK_BATCH_SIZE, [str(vec)], True, job.params["options"],
                                            UI_WORK / "check"))
        run_id = _run_id_from(out)
        final = UI_WORK / "check" / run_id / "final_results.json" if run_id else None
        if rc != 0 or not final or not final.exists():
            results[pipeline] = {"verdict": "RUN FAILED", "run_id": run_id}
            continue
        rc2, out2 = job.run([PY, "-u", "tools/reference.py", "-o", str(ref), "--compare", str(final)])
        m = re.search(r"records processed\s*:\s*(\d+)\s*\(parsed (\d+), malformed (\d+)\)", out)
        results[pipeline] = {"verdict": _verdict(out2), "run_id": run_id,
                             "records": int(m.group(1)) if m else None,
                             "parsed": int(m.group(2)) if m else None,
                             "malformed": int(m.group(3)) if m else None}
        job.result["checks"] = dict(results)
    job.finish("stopped" if job.stop_requested else "done", checks=results)


def _inputs_from_result(final: Path) -> list[str]:
    """Input files of a run that is not in the database (a dry run): recognised by its record
    count, which is unique for each input choice of this console."""
    with open(final, encoding="utf-8") as fh:
        records = json.load(fh)["totals"]["record_count"]
    for choice, expected in EXPECTED_RECORDS.items():
        if records == expected:
            return resolve_inputs(choice)
    raise RuntimeError(f"cannot tell which input files this run read ({records:,} records): "
                       "compare it on the command line with tools/reference.py --input ... --compare")


def job_verify(job: Job) -> None:
    """A stored run's final_results.json against tools/reference.py for the same input files."""
    run_id = job.params["run_id"]
    final = REPO / "work" / run_id / "final_results.json"
    if not final.exists():
        raise RuntimeError(f"{final} not found (runs are verifiable on the machine that ran them)")
    inputs = job.params.get("inputs") or _inputs_from_result(final)
    ref = _reference_for(inputs, job)
    rc, out = job.run([PY, "-u", "tools/reference.py", "-o", str(ref), "--compare", str(final)])
    job.finish("done", verdict=_verdict(out), run_id=run_id)


# ======================================================================= HTTP
class Handler(BaseHTTPRequestHandler):
    server_version = "nasa-etl-ui"

    def log_message(self, fmt, *args):  # keep the terminal quiet
        pass

    # ---------------------------------------------------------------- plumbing
    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code: int = 200) -> None:
        self._send(code, json.dumps(obj, default=_jsonable).encode("utf-8"), "application/json")

    def _error(self, code: int, msg: str) -> None:
        self._json({"error": msg}, code)

    def _body(self) -> dict:
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}") if n else {}

    # ---------------------------------------------------------------- GET
    def do_GET(self):  # noqa: N802
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        path = url.path
        try:
            if path in ("/", "/index.html"):
                return self._static("index.html")
            if path.startswith("/static/"):
                return self._static(path[len("/static/"):])
            if path == "/api/info":
                return self._json(info())
            if path == "/api/env":
                return self._json(check_environment())
            if path == "/api/runs":
                return self._json(list_runs())
            if path.startswith("/api/runs/"):
                run_id = path.rsplit("/", 1)[1]
                if not RUN_ID_RE.match(run_id):
                    return self._error(400, "bad run id")
                return self._json(run_detail(run_id))
            if path == "/api/compare":
                a, b = q.get("a"), q.get("b")
                if (a and not RUN_ID_RE.match(a)) or (b and not RUN_ID_RE.match(b)):
                    return self._error(400, "bad run id")
                return self._json(compare(a, b))
            if path == "/api/db":
                return self._json(database_overview())
            if path == "/api/jobs/current":
                j = JOBS.current
                return self._json(j.summary() if j else None)
            m = re.fullmatch(r"/api/jobs/([0-9a-f]{10})/events", path)
            if m:
                return self._events(m.group(1), int(q.get("from", 0)))
            return self._error(404, "not found")
        except KeyError as e:
            return self._error(404, f"not found: {e}")
        except ImportError as e:
            return self._error(503, f"{e} (pip install -r requirements.txt)")
        except Exception as e:  # noqa: BLE001
            msg = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
            return self._error(503 if "connect" in msg.lower() or "server" in msg.lower() else 500,
                               f"{type(e).__name__}: {msg}")

    def _static(self, name: str) -> None:
        if name not in STATIC_FILES:
            return self._error(404, "not found")
        self._send(200, (STATIC / name).read_bytes(), STATIC_FILES[name] + "; charset=utf-8")

    def _events(self, job_id: str, start: int) -> None:
        """Server-sent events: every output line of the job, then one 'end' event."""
        job = JOBS.all.get(job_id)
        if not job:
            return self._error(404, "no such job")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        i = max(0, start)
        try:
            while True:
                with job.cond:
                    if i >= len(job.lines) and job.state == "running":
                        job.cond.wait(timeout=10)
                    new, state = job.lines[i:], job.state
                for line in new:
                    self.wfile.write(f"data: {json.dumps({'i': i, 'line': line})}\n\n".encode("utf-8"))
                    i += 1
                if state != "running" and i >= len(job.lines):
                    self.wfile.write(f"event: end\ndata: {json.dumps(job.summary(), default=_jsonable)}\n\n"
                                     .encode("utf-8"))
                    self.wfile.flush()
                    return
                if not new:
                    self.wfile.write(b": keep-alive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return

    # ---------------------------------------------------------------- POST
    def do_POST(self):  # noqa: N802
        path = urlparse(self.path).path
        # the UI only talks to itself: refuse requests sent from other web pages
        origin = self.headers.get("Origin")
        if origin and urlparse(origin).netloc != self.headers.get("Host"):
            return self._error(403, "cross-origin request refused")
        try:
            body = self._body()
            if path == "/api/jobs":
                return self._start_job(body)
            m = re.fullmatch(r"/api/jobs/([0-9a-f]{10})/stop", path)
            if m:
                job = JOBS.all.get(m.group(1))
                if not job:
                    return self._error(404, "no such job")
                job.stop()
                return self._json(job.summary())
            return self._error(404, "not found")
        except (ValueError, KeyError, TypeError) as e:
            return self._error(400, str(e))
        except RuntimeError as e:
            return self._error(409, str(e))

    def _start_job(self, body: dict) -> None:
        kind = body.get("kind")
        options = [str(o).strip() for o in body.get("options", []) if str(o).strip()]
        bad = [o for o in options if not OPT_RE.match(o)]
        if bad:
            raise ValueError(f"options must look like key=value: {bad[0]!r}")
        if kind == "run":
            pipeline = body.get("pipeline")
            if pipeline not in PIPELINES:
                raise ValueError("unknown pipeline")
            batch_size = int(body.get("batch_size", 0))
            if not 1 <= batch_size <= 50_000_000:
                raise ValueError("batch size must be between 1 and 50,000,000")
            choice = body.get("input", "full")
            if choice not in EXPECTED_RECORDS:
                raise ValueError("unknown input")
            resolve_inputs(choice)  # fail now if the dataset is missing
            params = {"pipeline": pipeline, "batch_size": batch_size, "input": choice,
                      "dry_run": bool(body.get("dry_run")), "options": options,
                      "expected_records": EXPECTED_RECORDS[choice]}
            title = f"{pipeline} run, batch size {batch_size:,}" + (" (dry run)" if params["dry_run"] else "")
            job = JOBS.start(Job("run", title, params), job_run)
        elif kind == "check":
            pipelines = [p for p in body.get("pipelines", []) if p in PIPELINES]
            if not pipelines:
                raise ValueError("choose at least one pipeline")
            job = JOBS.start(Job("check", "correctness check: " + ", ".join(pipelines),
                                 {"pipelines": pipelines, "options": options}), job_check)
        elif kind == "verify":
            run_id = str(body.get("run_id", ""))
            if not RUN_ID_RE.match(run_id):
                raise ValueError("bad run id")
            inputs = None
            try:
                found = [r for r in list_runs() if r["run_id"] == run_id]
                if found and found[0].get("input_files"):
                    inputs = found[0]["input_files"].split(",")
            except Exception:  # noqa: BLE001  (dry runs are not in the database)
                pass
            job = JOBS.start(Job("verify", f"reference check of {run_id}",
                                 {"run_id": run_id, "inputs": inputs}), job_verify)
        else:
            raise ValueError("unknown job kind")
        self._json(job.summary(), 201)


def main() -> int:
    ap = argparse.ArgumentParser(description="Demo console for the NASA log ETL")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--host", default="127.0.0.1", help="default 127.0.0.1 (this machine only)")
    ap.add_argument("--no-browser", action="store_true")
    a = ap.parse_args()
    server = ThreadingHTTPServer((a.host, a.port), Handler)
    server.daemon_threads = True
    url = f"http://{'127.0.0.1' if a.host in ('0.0.0.0', '') else a.host}:{a.port}/"
    print(f"NASA log ETL demo console: {url}   (Ctrl-C to stop)", flush=True)
    if not a.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if JOBS.current and JOBS.current.state == "running":
            JOBS.current.stop()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
