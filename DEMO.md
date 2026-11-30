# Demonstration guide

How to run the live demo and record the Phase 2 video.

```bash
python demo.py        # menu: demo console in the browser, guided demo in the terminal, or machine check
```

---

## What the video has to show

From *Video Presentation Requirements* and *Implementation Constraints* in the project statement, and where each one appears in the sequence below:

| Required | Shown in | Who |
|---|---|---|
| Interface for pipeline selection | `python demo.py` menu, then the console's **Run** tab | Member 2 (then everyone) |
| Execution of at least one run | a live full-dataset run of each pipeline | everyone |
| Generation of results | run summary → **Results** tab | everyone |
| Storage of the aggregated output in PostgreSQL | **Database** tab + one `psql` query | Member 3 |
| Reporting output with runtime and batch statistics | **Results** tab + `python report.py` | Member 1 |
| Same backend switchable, same outputs | **Correctness** (all four) + **Compare** (all four identical) | Member 4 |
| Batching: IDs from 1, last batch smaller, average batch size | live batch table during each run | Member 2 |
| Same batch size for every pipeline | all live runs use **500,000** | everyone |
| No preprocessing; malformed lines counted, not dropped | input is the raw `.gz`; "1 malformed" in every run, listed with its record number | Member 2, Member 1 |
| Names and webcams of all members, everyone participating | opening round + one segment per member | everyone |

Showing slides, screenshots or old result tables in place of a live run is not accepted. Every result
shown has to come from a run started on camera, or from a stored run whose start is shown.

---

## 1. One-time setup (each member, on their own machine)

```bash
git pull
pip install -r requirements.txt
# dataset: both files into data/ (keep them as .gz)
curl -o data/NASA_access_log_Jul95.gz https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
curl -o data/NASA_access_log_Aug95.gz https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
# PostgreSQL: user nasa / password nasa / database nasa_etl, then the schema
psql -U nasa -d nasa_etl -f schema/postgres_schema.sql
```

Reload the schema after every `git pull` that changes `schema/postgres_schema.sql` (for example the
`malformed_records` table). Reloading deletes the stored runs, so do it **before** the rehearsal,
not after.

Then the engine for your pipeline. Add these lines to your shell profile so every new terminal has them:

| Member | Pipeline | Needs |
|---|---|---|
| 1 | MapReduce | `JAVA_HOME` (JDK 8–17), `HADOOP_HOME` (Hadoop 3.x tarball) |
| 2 | Pig | `JAVA_HOME`, `HADOOP_HOME`, `PIG_HOME` (Pig 0.17/0.18) |
| 3 | Hive | Docker; `docker start nasa-hive` (first-time setup: top of `pipelines/hive/runner.py`) |
| 4 | MongoDB | a running `mongod`; `pip install pymongo` |

Check the machine. Everything for your pipeline must say `found`:

```bash
python demo.py --check --pipeline mapreduce      # or pig / hive / mongodb
```

---

## 2. Agree before recording

1. **Batch size for the live runs: 500,000** (7 batches, the last one holds 461,613 records).
   Every pipeline uses the same value.
2. **One database for the comparison.** Each machine normally has its own PostgreSQL, but the
   final "all four pipelines identical" comparison needs all four runs in one database. Pick one:
   * **Shared database (simplest):** one free hosted PostgreSQL (for example Neon or Supabase).
     Load `schema/postgres_schema.sql` into it once. Then every member sets
     `NASA_DB_HOST`, `NASA_DB_PORT`, `NASA_DB_USER`, `NASA_DB_PASSWORD`, `NASA_DB_NAME`
     (and `PGSSLMODE=require`) before starting the demo.
   * **Export and import:** each member runs locally, then exports their runs:
     ```bash
     pg_dump -U nasa -a -t runs -t batches -t q1_daily_traffic -t q2_top_resources -t q3_hourly_errors nasa_etl > member1_runs.sql
     ```
     Member 4 loads all files before recording (`psql -U nasa -d nasa_etl -f member1_runs.sql`).
     Run ids are unique, so nothing collides.
3. **Rehearse once, the day before.** It also confirms the engine works end to end:
   ```bash
   python demo.py --terminal --pipeline <yours> --batch-size 500000 --yes
   ```
   Expect `CORRECTNESS CHECK: IDENTICAL`, a completed run, the report, and `REFERENCE CHECK: IDENTICAL`.
4. Member 2 also runs Pig once at **100,000** before recording, for the batching comparison.

---

## 3. Recording

**Setup:** one video call that is recorded. Webcams on, display names set to your real names, and
each member shares their own screen during their segment. Set the browser zoom to 125% and use a
large terminal font. Close other heavy programs: the engines need the memory.

Each presenter starts the demo console in their own terminal:

```bash
python demo.py --browser            # same as: python ui/server.py
```

Then they choose their member at the top right. The left column lists their steps and ticks them off.

### Sequence (about 18 minutes)

| # | Time | Who | What to do and say |
|---|---|---|---|
| 0 | 1 min | everyone | Each member: name, role, the engine they built. |
| 1 | 2 min | Member 4 | **The problem and the design.** One ETL, four engines, one PostgreSQL report. Shared rules: `docs/PARSING_RULES.md`, the two shared regex files, 51 test vectors, `tools/reference.py`. Batches are only ingested; Q1–Q3 run once over all batches, so the results do not depend on the batch size. |
| 2 | 4 min | Member 2 | **Interface, batching, Pig.** Run `python demo.py` and show the menu: this is the pipeline-selection interface. In the console: **Setup**, then **Run** → Pig, batch 500,000, full dataset, store in PostgreSQL → Start. While it runs: the raw `.gz` is read unchanged; batches 1, 2, 3… appear with their record and malformed counts; the last batch is smaller; the timer runs from the first read until the commit. When it finishes: runtime, 7 batches, average 494,516.14. Then **Compare → Two runs**: Pig at 500,000 and at 100,000 give identical results with a different runtime. |
| 3 | 4 min | Member 1 | **MapReduce and the reporting module.** **Correctness** → MapReduce → IDENTICAL. **Run** → MapReduce, 500,000, full → Start (about 2 minutes: one map-only Hadoop job per batch, then the Q1–Q3 jobs). **Results**: runtime, batch IDs 1…7, batch size, average batch size, the malformed record (no. 1,891,715, `alyssa.p`: counted, not dropped), then Q1 (daily chart; the hatched days have no data), Q2 (top 20), Q3 (error-rate heatmap). Each result shows pipeline, run id, batch id and executed time. Then in the terminal: `python report.py --pipeline mapreduce`. The report is separate from the ETL, so rendering it is not part of the runtime. |
| 4 | 4 min | Member 3 | **Hive, the schema and the loader.** **Run** → Hive, 500,000, full → Start. **Database**: the six tables and the view, keys and CHECK constraints, and what the loader refuses. Show the storage directly in `psql`: `SELECT run_id, pipeline_name, batch_id, executed_at, rank_no, resource_path, request_count FROM q2_top_resources ORDER BY executed_at DESC, rank_no LIMIT 5;` |
| 5 | 3 min | Member 4 | **MongoDB and equivalence.** **Run** → MongoDB, 500,000, full → Start. On the finished run: **Check against reference** → IDENTICAL. **Correctness** with all four pipelines ticked → four times IDENTICAL. **Compare** → latest run of each pipeline: Q1, Q2 and Q3 identical for all four, plus the runtimes side by side. |
| 6 | 1–2 min | everyone | **Observations.** Runtime ranking at 500,000; why (engine start-up per batch, how the final aggregation works); difficulty and suitability of each engine. One sentence each. |

**Long runs.** Keep recording while a run works and talk over it. If a run takes several minutes you
may speed up the waiting part in editing, as long as its start and end stay visible. Put "sped up"
on screen. Never replace a run with a recording of an earlier one.

**Same results everywhere.** For the full dataset, every pipeline must show:
3,461,613 records, 1 malformed (record 1,891,715), Q1 = 295 rows, Q2 = 20, Q3 = 1,369,
and Q2 rank 1 `/images/NASA-logosmall.gif` with 208,723 requests.

---

## 4. Without the browser

The guided terminal demo walks through the same steps:

```bash
python demo.py --terminal
```

It asks who is presenting (or which pipeline), checks the machine, asks for the batch size, the input
and whether to store the results. Then it runs, in order:

1. the correctness check (51 test lines)
2. the ETL run
3. the report of that run from PostgreSQL (`report.py`)
4. the reference check
5. the comparison with the other pipelines (`report.py --compare`)

The plain commands it uses:

```bash
python orchestrator.py -p <pipeline> -b 500000                   # the tool itself (menu without -p)
python report.py --pipeline <pipeline>                           # report of the latest run
python report.py --compare                                       # all pipelines side by side
python tools/reference.py --compare work/<run_id>/final_results.json
```

---

## 5. Benchmarks for the compact report

The report needs a runtime comparison at equal batch sizes. Run all four pipelines at each size,
in turn, on the database used for the comparison:

```bash
for b in 100000 500000 1000000; do
  python demo.py --terminal --pipeline <yours> --batch-size $b --yes --no-check-first
done
```

After all four pipelines have run at one batch size, take that table from the **Compare** tab
(or `python report.py --compare`) before moving to the next size: the comparison always uses each
pipeline's latest run. `python report.py --list` lists every run with its batch size and runtime.

---

## 6. If something goes wrong

| Symptom | Fix |
|---|---|
| Setup says `missing` | Follow the → hint. Restart `python demo.py` from a terminal that has the variables set. |
| "PostgreSQL is not reachable" | Start PostgreSQL (Postgres.app: open it); check the `NASA_DB_*` variables. |
| "relation runs does not exist", or "no malformed_records table" | `psql -U nasa -d nasa_etl -f schema/postgres_schema.sql` (this empties the tables) |
| A run hangs or must be stopped | **Stop** in the console, or Ctrl-C in the terminal. The run is stored as FAILED and the engine cleans up. |
| Compare shows DIFFERENT | Check that both runs used the full dataset. Then rerun the correctness check for that pipeline. |
| Port 8765 already in use | `python demo.py --browser --port 8800` |
| Hive: container not running | `docker start nasa-hive`, wait about 30 seconds |
| MongoDB: server not found | start `mongod`, or set `NASA_MONGO_URI` |
