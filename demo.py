#!/usr/bin/env python3
"""
Start the demonstration.

    python demo.py

Asks who is presenting and which pipeline, checks this machine, then either
  1. opens the demo console in the browser (ui/server.py), or
  2. runs a guided demo in this terminal:
        correctness check (51 test lines)  ->  ETL run, stored in PostgreSQL
        ->  report of that run from PostgreSQL (report.py)  ->  comparison with the other pipelines

Without questions (e.g. for a rehearsal):
    python demo.py --terminal --pipeline pig --batch-size 500000 --yes
    python demo.py --browser
    python demo.py --check                 # only check this machine

Run it from the terminal in which your pipeline already works (JAVA_HOME, HADOOP_HOME, PIG_HOME,
Docker for Hive, MongoDB, NASA_DB_* ...): the pipelines inherit this environment.
The run sheet for the video is in DEMO.md.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO))
os.chdir(REPO)

from ui import server as console  # noqa: E402  (environment checks, inputs, reference cache)

PY = sys.executable
TEAM_BATCH_SIZE = 500_000          # agree on one value: every pipeline must use the same one
MEMBERS = {
    "1": ("mapreduce", "Member 1 · MapReduce pipeline + reporting module"),
    "2": ("pig", "Member 2 · Pig pipeline + orchestrator and batching"),
    "3": ("hive", "Member 3 · Hive pipeline + database schema and loader"),
    "4": ("mongodb", "Member 4 · MongoDB pipeline + parsing rules and equivalence"),
}
LABEL = {"mapreduce": "MapReduce", "pig": "Pig", "hive": "Hive", "mongodb": "MongoDB"}
INPUTS = {
    "full": "Full dataset: NASA_access_log_Jul95 + Aug95 (3,461,613 lines)",
    "jul": "July only (1,891,715 lines)",
    "aug": "August only (1,569,898 lines)",
    "vectors": "The 51 test lines (quick rehearsal)",
}

# ---------------------------------------------------------------- terminal output
_TTY = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
def _c(code: str, s: str) -> str: return f"\033[{code}m{s}\033[0m" if _TTY else s
def bold(s): return _c("1", s)
def dim(s): return _c("2", s)
def green(s): return _c("32", s)
def red(s): return _c("31", s)


def rule(title: str = "") -> None:
    print()
    print(bold(title) if title else "")
    print("─" * min(78, max(len(title), 40)))


def ask(prompt: str, default: str | None = None, choices: list[str] | None = None) -> str:
    while True:
        suffix = f" [{default}]" if default is not None else ""
        try:
            answer = input(f"{prompt}{suffix}: ").strip()
        except EOFError:
            answer = ""
        answer = answer or (default or "")
        if not choices or answer.lower() in choices:
            return answer.lower() if choices else answer
        print(f"  please answer one of: {', '.join(choices)}")


def yes(prompt: str, default: bool = True) -> bool:
    return ask(f"{prompt} (y/n)", "y" if default else "n", ["y", "n", "yes", "no"]).startswith("y")


# ---------------------------------------------------------------- machine check
def show_environment(env: dict, pipeline: str | None) -> bool:
    """Print what this machine has. Returns True if everything for `pipeline` is there."""
    def block(title, items):
        ok = all(i["ok"] for i in items)
        print(f"\n{green('READY    ') if ok else red('NOT READY')}  {bold(title)}")
        for i in items:
            mark = green("found  ") if i["ok"] else red("missing")
            print(f"   {mark}  {i['name']:<26} {dim(i['detail'][:70])}")
            if not i["ok"] and i["hint"]:
                print(f"            {'':<26} → {i['hint']}")
        return ok
    ok = block("Shared: Python, dataset, PostgreSQL", env["shared"])
    for p, items in env["pipelines"].items():
        if pipeline is None or p == pipeline:
            ok = block(f"{LABEL[p]} pipeline", items) and ok
    return ok


def pipeline_ready(env: dict, p: str) -> bool:
    return all(i["ok"] for i in env["pipelines"][p])


def db_ready(env: dict) -> bool:
    return next(i for i in env["shared"] if i["name"] == "PostgreSQL")["ok"]


# ---------------------------------------------------------------- running the tool
def run_streaming(argv: list[str]) -> tuple[int, str]:
    """Run a command, show its output live, return (exit code, output)."""
    shown = " ".join("python" if a == PY else (f'"{a}"' if " " in a else a) for a in argv)
    print(dim(f"$ {shown}"), flush=True)
    proc = subprocess.Popen(argv, cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                            errors="replace", bufsize=1, env=dict(os.environ, PYTHONUNBUFFERED="1"))
    out = []
    try:
        for line in proc.stdout:  # type: ignore[union-attr]
            out.append(line)
            print(line, end="", flush=True)
        return proc.wait(), "".join(out)
    except KeyboardInterrupt:
        print(red("\nStopping… (the run is recorded as FAILED and the engine cleans up)"))
        try:
            return proc.wait(timeout=60), "".join(out)
        except subprocess.TimeoutExpired:
            proc.kill()
            return proc.wait(), "".join(out)


def run_id_of(text: str) -> str | None:
    m = re.search(r"run id\s*:\s*(\S+)", text)
    return m.group(1) if m else None


def reference_for(inputs: list[str]) -> Path:
    ref = console.reference_path(inputs)
    if not ref.exists():
        print(dim("computing the reference results for these input files (plain Python, once)…"))
        rc, _ = run_streaming([PY, "-u", "tools/reference.py", "-i", *inputs, "-o", str(ref)])
        if rc != 0:
            raise SystemExit(red("tools/reference.py failed"))
    return ref


def compare_with_reference(final_json: Path, inputs: list[str]) -> str:
    ref = reference_for(inputs)
    rc, out = run_streaming([PY, "-u", "tools/reference.py", "-o", str(ref), "--compare", str(final_json)])
    return "IDENTICAL" if re.search(r"^IDENTICAL:", out, re.M) else "DIFFERENT"


def correctness_check(pipeline: str, options: list[str]) -> bool:
    vec = console.vectors_file()
    argv = console.orchestrator_argv(pipeline, console.CHECK_BATCH_SIZE, [str(vec)], True, options,
                                     console.UI_WORK / "check")
    rc, out = run_streaming(argv)
    rid = run_id_of(out)
    final = console.UI_WORK / "check" / rid / "final_results.json" if rid else None
    if rc != 0 or not final or not final.exists():
        print(red("\nCORRECTNESS CHECK: the run failed (see the output above)"))
        return False
    verdict = compare_with_reference(final, [str(vec)])
    print(bold("\nCORRECTNESS CHECK: ") + (green(verdict) if verdict == "IDENTICAL" else red(verdict)) +
          dim("   (51 test lines, Q1/Q2/Q3 compared row by row with tools/reference.py)"))
    return verdict == "IDENTICAL"


# ---------------------------------------------------------------- the guided terminal demo
def terminal_demo(a: argparse.Namespace) -> int:
    rule("1 · Who is presenting?")
    if a.pipeline:
        pipeline = a.pipeline
    else:
        for k, (p, desc) in MEMBERS.items():
            print(f"  {k}. {desc}")
        print("  5. Choose a pipeline directly")
        who = ask("Choose", "1", ["1", "2", "3", "4", "5"])
        pipeline = MEMBERS[who][0] if who in MEMBERS else None

    print(dim("\nchecking this machine…"))
    env = console.check_environment()
    if pipeline is None:
        rule("Pipeline")
        names = list(LABEL)
        for i, p in enumerate(names, 1):
            print(f"  {i}. {LABEL[p]:<10} {green('ready') if pipeline_ready(env, p) else red('not ready on this machine')}")
        pipeline = names[int(ask("Choose the pipeline", "1", ["1", "2", "3", "4"])) - 1]

    rule(f"2 · This machine ({LABEL[pipeline]})")
    ready = show_environment(env, pipeline)
    if not ready:
        print(red("\nSomething is missing (see → hints above)."))
        if a.yes or not yes("Continue anyway?", False):
            return 1

    rule("3 · Run settings")
    batch_size = a.batch_size or int(ask(f"Batch size (records per batch; use the SAME value for every pipeline)",
                                         str(TEAM_BATCH_SIZE)).replace(",", "").replace("_", ""))
    if a.input:
        choice = a.input
    elif a.yes:
        choice = "full"
    else:
        keys = list(INPUTS)
        for i, k in enumerate(keys, 1):
            print(f"  {i}. {INPUTS[k]}")
        choice = keys[int(ask("Input", "1", ["1", "2", "3", "4"])) - 1]
    dry_run = a.dry_run
    if not dry_run and not db_ready(env):
        print(red("PostgreSQL is not reachable, so the results cannot be stored."))
        if a.yes or not yes("Do a dry run instead (results only written as JSON)?", True):
            return 1
        dry_run = True
    elif not dry_run and not a.yes:
        dry_run = not yes("Store the results in PostgreSQL? (needed for the report)", True)
    do_check = a.check_first if a.check_first is not None else (True if a.yes else yes(
        "First run the correctness check on the 51 test lines (about 1 minute)?", True))
    options = a.opt or []

    inputs = console.resolve_inputs(choice)
    cmd = console.orchestrator_argv(pipeline, batch_size, inputs, dry_run, options)
    print(f"\n  pipeline    {bold(LABEL[pipeline])}\n  batch size  {batch_size:,}\n  input       {INPUTS[choice]}"
          f"\n  results     {'dry run (JSON only)' if dry_run else 'stored in PostgreSQL'}")
    if not a.yes and not yes("\nStart?", True):
        return 0

    step = 4
    if do_check:
        rule(f"{step} · Correctness check: 51 test lines through {LABEL[pipeline]}")
        correctness_check(pipeline, options)
        step += 1

    rule(f"{step} · ETL run: {LABEL[pipeline]}, batch size {batch_size:,}")
    print(dim("The orchestrator reads the raw files as they are, cuts them into batches (IDs from 1), the engine\n"
              "parses each batch, then Q1–Q3 run over all batches and the results are written to PostgreSQL.\n"
              "Runtime = from reading the input until the results are committed.\n"))
    rc, out = run_streaming(cmd)
    run_id = run_id_of(out)
    if rc != 0 or "RUN COMPLETED" not in out:
        print(red("\nThe run did not complete (see the output above)."))
        return 1
    step += 1

    if not dry_run:
        rule(f"{step} · Report from PostgreSQL (report.py)")
        run_streaming([PY, "-u", "report.py", "--run-id", run_id, "--rows", str(a.rows)])
        step += 1

    final = REPO / "work" / run_id / "final_results.json"
    if final.exists() and (a.yes or yes("\nCheck this run against tools/reference.py (same input files)?", True)):
        rule(f"{step} · Reference check of {run_id}")
        verdict = compare_with_reference(final, inputs)
        print(bold("\nREFERENCE CHECK: ") + (green(verdict) if verdict == "IDENTICAL" else red(verdict)))
        step += 1

    # report.py --compare takes the latest run of each pipeline: only meaningful when they all
    # processed the same input, i.e. after a full-dataset run
    if not dry_run and choice == "full" and (a.yes or yes(
            "\nCompare with the latest run of the other pipelines (report.py --compare)?", True)):
        rule(f"{step} · Comparison across pipelines")
        print(dim("Latest successful run of each pipeline. Their runtimes are comparable only at the same batch size,\n"
                  "and each pipeline's latest run should be a full-dataset run.\n"))
        run_streaming([PY, "-u", "report.py", "--compare"])
    elif not dry_run and choice != "full":
        print(dim("\n(Comparison across pipelines skipped: it needs full-dataset runs. "
                  "Use the Compare tab of the console, which only compares full-dataset runs.)"))

    rule("Done")
    print(f"  run id: {bold(run_id or '?')}")
    print("  The same results with charts:  python demo.py --browser   (Results and Compare tabs)")
    return 0


# ---------------------------------------------------------------- entry point
def main() -> int:
    ap = argparse.ArgumentParser(description="Start the NASA log ETL demonstration",
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--browser", action="store_true", help="open the demo console in the browser")
    mode.add_argument("--terminal", action="store_true", help="guided demo in this terminal")
    mode.add_argument("--check", action="store_true", help="only check this machine")
    ap.add_argument("--pipeline", "-p", choices=list(LABEL))
    ap.add_argument("--batch-size", "-b", type=int)
    ap.add_argument("--input", choices=list(INPUTS))
    ap.add_argument("--dry-run", action="store_true", help="do not store in PostgreSQL")
    ap.add_argument("--check-first", dest="check_first", action="store_true", default=None,
                    help="run the correctness check before the run")
    ap.add_argument("--no-check-first", dest="check_first", action="store_false")
    ap.add_argument("--opt", action="append", metavar="KEY=VALUE", help="engine option, passed to the orchestrator")
    ap.add_argument("--rows", type=int, default=10, help="rows per query in the terminal report (default 10)")
    ap.add_argument("--port", type=int, default=8765, help="port of the demo console (default 8765)")
    ap.add_argument("--yes", "-y", action="store_true", help="accept all defaults, ask nothing")
    a = ap.parse_args()

    print(bold("\nNASA HTTP log ETL · demonstration"))
    print(dim("One ETL, four engines (MapReduce, Pig, Hive, MongoDB), results in PostgreSQL."))

    if a.check:
        ok = show_environment(console.check_environment(), a.pipeline)
        return 0 if ok else 1

    if not (a.browser or a.terminal):
        if a.yes:
            a.terminal = True
        else:
            rule("How do you want to demonstrate?")
            print("  1. Demo console in the browser   (pipeline selection, live run, results, charts, comparison)")
            print("  2. Guided demo in this terminal  (check → run → report → comparison)")
            print("  3. Only check this machine")
            choice = ask("Choose", "1", ["1", "2", "3"])
            if choice == "3":
                return 0 if show_environment(console.check_environment(), None) else 1
            a.browser, a.terminal = choice == "1", choice == "2"

    if a.browser:
        print(f"\nStarting the demo console on http://127.0.0.1:{a.port}/  — press Ctrl-C here to stop it.")
        try:
            return subprocess.call([PY, str(REPO / "ui" / "server.py"), "--port", str(a.port)])
        except KeyboardInterrupt:
            return 0
    try:
        return terminal_demo(a)
    except KeyboardInterrupt:
        print(red("\nDemo stopped."))
        return 130


if __name__ == "__main__":
    sys.exit(main())
