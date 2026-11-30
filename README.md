# Multi-Pipeline ETL for NASA HTTP Logs (DAS 839)

The same ETL and the same three queries over the raw NASA web-server logs, run on one of
**MapReduce, Pig, Hive or MongoDB**, with the results loaded into **PostgreSQL** and shown by a
reporting module and a web console.

## Contents

1. [Quick start (WSL)](#1-quick-start-wsl)
2. [Using the web console](#2-using-the-web-console)
3. [Command-line reference](#3-command-line-reference)
4. [One-time setup on a new machine](#4-one-time-setup-on-a-new-machine)
5. [How it works](#5-how-it-works)
6. [The four pipelines](#6-the-four-pipelines)
7. [Database and loader](#7-database-and-loader)
8. [Malformed records](#8-malformed-records)
9. [Checking correctness](#9-checking-correctness)
10. [Repository layout](#10-repository-layout)
11. [Troubleshooting](#11-troubleshooting)
12. [Adding a pipeline](#12-adding-a-pipeline)

---

## 1. Quick start (WSL)

Everything runs natively inside **WSL Ubuntu 24.04** (no Docker). PostgreSQL, MongoDB and
HiveServer2 start automatically with Ubuntu. If the machine is not set up yet, see
[section 4](#4-one-time-setup-on-a-new-machine).

```bash
wsl -d Ubuntu-24.04          # from Windows; opens in /mnt/d/Projects/NoSQL/Project with everything on the PATH
```

```bash
python demo.py --browser                    # web console -> open http://localhost:8765 in the Windows browser
python orchestrator.py                      # or: terminal menu to choose the pipeline
python orchestrator.py -p hive -b 500000    # one full run, stored in PostgreSQL
python report.py                            # report of the latest run
```

* Give Hive 30–60 s after Ubuntu starts before the first Hive run.
* Use **the same batch size for every pipeline** you compare (the team uses **500,000**).
* For the live demo and the video, follow [DEMO.md](DEMO.md).

## 2. Using the web console

Start it with `python demo.py --browser` (or `python ui/server.py`) and open
**http://localhost:8765**. It runs the same commands as the terminal and only reads the
database; it never computes results itself.

| Page | What it is for |
|---|---|
| **Overview** | What the tool does, the data flow, the four engines (ready or not), an **evaluation checklist** linking every requirement of the project statement to where it is shown, and the team. |
| **Run a pipeline** | Pick one engine, a batch size and the input, then **Start run**. Shows the phases, timer, live batch table and, at the end, a summary with **Open the report**. Switch off “Store in PostgreSQL” for a dry run. |
| **Results & report** | Choose a stored run: its metadata (pipeline, runtime, batch size, batch IDs, average batch size, malformed count) and tabs for Query 1, 2, 3, the batches and the malformed records. **Check against the reference** compares it with `tools/reference.py`. |
| **Compare pipelines** | Latest full run of each engine: runtime chart and whether all engines stored identical results; or any two runs (e.g. two batch sizes). |
| **Correctness** | One click runs the 51 test lines through every engine and compares each with the reference; also lists the parsing rules. |
| **Database** | Every stored run (click one for its report), row counts, the rules the schema enforces, columns and constraints. |
| **System status** | What this machine provides for each engine (Java, Hadoop, Pig, Hive, MongoDB, PostgreSQL, dataset). |

Typical use: **Run a pipeline** → **Open the report** → **Check against the reference** → after
all four engines have run, **Compare pipelines**. A run in progress shows in the sidebar, with a
Stop button. Member names on the Overview are set in the `TEAM` list at the top of `ui/static/app.js`.

## 3. Command-line reference

```bash
# run
python orchestrator.py                                   # menu: choose the pipeline
python orchestrator.py -p <mapreduce|pig|hive|mongodb> -b 500000
python orchestrator.py -p pig -b 500000 --dry-run         # validate everything, store nothing
python orchestrator.py -p hive -i data/NASA_access_log_Jul95.gz   # other input files
python orchestrator.py -p hive --opt key=value            # engine-specific options (see each runner's docstring)

# report (reads PostgreSQL only; not part of the runtime)
python report.py                                         # latest successful run: header, batches, malformed, Q1-Q3
python report.py --run-id <run_id> --rows all
python report.py --pipeline hive                         # latest run of one engine
python report.py --list                                  # all runs
python report.py --compare                               # latest run of each engine side by side + identical check

# checks
python common/parser.py --test                           # the shared parsing rules on the 51 test lines
python pipelines/<hive|mapreduce|mongodb>/runner.py --test   # one engine on the 51 test lines
python tools/reference.py                                # expected results -> work/reference.json (~30 s)
python tools/reference.py --compare work/<run_id>/final_results.json   # must print IDENTICAL
python -m db_loader validate work/<run_id>/final_results.json          # output contract, no database needed

# database
PGPASSWORD=nasa psql -h localhost -U nasa -d nasa_etl    # e.g. SELECT * FROM v_run_summary;
```

## 4. One-time setup on a new machine

Hadoop, Hive and Pig do not run on Windows directly, so everything is installed inside WSL Ubuntu
24.04. These are the versions the pipelines were verified with:

| Tool | Version | Where |
|---|---|---|
| Java (OpenJDK) | 8 | `apt install openjdk-8-jdk-headless` |
| Hadoop | 3.3.6 | `/opt/nasa/tools/hadoop-3.3.6` |
| Tez (Hive's engine, local mode) | 0.10.4 | `/opt/nasa/tools/apache-tez-0.10.4-bin` |
| Hive | 4.0.1 | `/opt/nasa/tools/apache-hive-4.0.1-bin` |
| Pig | 0.18.0 (Hadoop 3 build) | `/opt/nasa/tools/pig-0.18.0` |
| MongoDB | 8.0 | apt repository `repo.mongodb.org`, service `mongod` |
| PostgreSQL | 16 | `apt install postgresql`, user/password `nasa`/`nasa`, database `nasa_etl` |
| Python | 3.12 | virtual environment `/opt/nasa/venv` with `requirements.txt` |

Steps, in short:

1. `wsl --install -d Ubuntu-24.04` (PowerShell as administrator), create your Linux user.
2. Install Java 8, Python, PostgreSQL and MongoDB with `apt`; download the Hadoop, Tez, Hive and
   Pig tarballs from `archive.apache.org/dist/` into `/opt/nasa/tools`.
3. Put the environment in `/etc/profile.d/nasa.sh` (`JAVA_HOME`, `HADOOP_HOME`, `TEZ_HOME`,
   `HIVE_HOME`, `PIG_HOME`, `HADOOP_CLASSPATH=$TEZ_HOME/*:$TEZ_HOME/lib/*`, `PATH` with
   `/opt/nasa/venv/bin`) and load it from `~/.bashrc`.
4. Hive: `hive-site.xml` with `hive.execution.engine=tez`, `tez.local.mode=true`, an embedded
   Derby metastore, then `schematool -dbType derby -initOrUpgradeSchema`. HiveServer2 runs as a
   systemd service with **`HADOOP_CLIENT_OPTS=-Xmx4G`** (the default 1 GB runs out of memory).
5. `/etc/wsl.conf`: `systemd=true` (services start with Ubuntu), your user as default, and
   `[automount] options = "metadata,uid=1000,gid=1000,umask=022"` so Hadoop/Pig can set
   permissions on folders under `/mnt/d`.
6. PostgreSQL: create user `nasa` (password `nasa`) and database `nasa_etl`, then
   `psql -h localhost -U nasa -d nasa_etl -f schema/postgres_schema.sql`.
7. Dataset (not committed) into `data/`, kept as `.gz`:
   `NASA_access_log_Jul95.gz` and `NASA_access_log_Aug95.gz` from `https://ita.ee.lbl.gov/traces/`.
8. Check: `python demo.py --check` must say READY for all four pipelines.

Database connection settings (defaults in brackets): `NASA_DB_HOST` (localhost),
`NASA_DB_PORT` (5432), `NASA_DB_USER` (nasa), `NASA_DB_PASSWORD` (nasa), `NASA_DB_NAME` (nasa_etl).
MongoDB: `NASA_MONGO_URI` (mongodb://localhost:27017).

## 5. How it works

```
raw logs (.gz) ─► orchestrator ─► batch files 1..N ─► engine: ingest each batch ─► engine: Q1, Q2, Q3 once
                   (timer starts)                       (parse inside the engine)     (over all batches)
                                                                                           │
                   report.py / web console ◄── PostgreSQL ◄── DB loader (validates) ◄──────┘ (timer stops at commit)
```

* **No preprocessing.** The orchestrator only cuts the raw files into batches of N records,
  byte for byte. All parsing and aggregation happen inside the chosen engine.
* **Batches.** IDs start at 1; the last batch may be smaller and still counts. Average batch
  size = total records ÷ number of non-empty batches.
* **Runtime** = from opening the input until the final results are committed to PostgreSQL.
  Engine start-up checks, report rendering and installation are not included.
* **Queries run once, over all batches.** Top-20 lists and distinct-host counts cannot be combined
  from per-batch results, so each engine stores the parsed records of every batch and computes
  Q1–Q3 at the end. The results therefore do not depend on the batch size.
* **One write path.** Pipelines return plain data; only `db_loader/` writes to PostgreSQL.

The three queries:

| Query | Output columns |
|---|---|
| Q1 Daily traffic summary | `log_date, status_code, request_count, total_bytes` |
| Q2 Top 20 requested resources | `resource_path, request_count, total_bytes, distinct_host_count` |
| Q3 Hourly error analysis (status 400–599) | `log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts` |

The parsing rules (fields, missing or `-` bytes = 0, what is malformed) are in
[docs/PARSING_RULES.md](docs/PARSING_RULES.md); the two regexes live in `common/*.regex` and every
engine reads them from there.

## 6. The four pipelines

Every pipeline implements `prepare / ingest_batch / finalize / cleanup` from `pipelines/base.py`
and has its own folder under `pipelines/`.

**MapReduce** (`pipelines/mapreduce/`) — Hadoop Streaming jobs with Python map/reduce functions
(`mr_tasks.py`), local mode. Ingest: one map-only job per batch, counts via Hadoop counters.
Finalize: Q1, Q2, Q3 as concurrent jobs; Q2 ends with a single-reducer job for the global top 20.
Options: `mr_mode`, `reducers`, `local_tasks`, `parallel_queries`, `keep_mr_output`.

**Pig** (`pipelines/pig/`) — Pig Latin scripts in local mode. `ingest.pig` parses a batch with
`REGEX_EXTRACT_ALL` and stores it with `BinStorage`; `finalize.pig` computes Q1–Q3
(`GROUP`, nested `DISTINCT`, `ORDER … LIMIT 20`); `malformed.pig` lists malformed lines.

**Hive** (`pipelines/hive/`) — HiveQL through `beeline` (Hive 4 on Tez, local mode).
`ingest.hql`: an external `RegexSerDe` table over the untouched batch file (a non-matching line is
an all-NULL row = malformed), one multi-insert writes the parsed records (ORC, one partition per
batch) and the counts. `malformed.hql`: only for batches that have malformed lines.
`finalize.hql`: Q1–Q3 as `GROUP BY` queries. Hive's output for a failed step is in
`work/<run_id>/hive/scripts/*.log`.

**MongoDB** (`pipelines/mongodb/`) — raw lines inserted per batch, then aggregation pipelines
(`$regexFind`, `$group`, `$merge`) parse and aggregate inside MongoDB.

## 7. Database and loader

`schema/postgres_schema.sql` (re-running it **deletes all stored runs**):

| Table | Holds |
|---|---|
| `runs` | one row per run: pipeline, batch size, input files, status, runtime, error |
| `batches` | one row per batch: records, parsed, malformed, seconds |
| `malformed_records` | record number and text of every malformed line |
| `q1_daily_traffic`, `q2_top_resources`, `q3_hourly_errors` | query results; every row carries `pipeline_name`, `run_id`, `batch_id`, `executed_at` |
| `v_run_summary` (view) | per run: batches, totals, average batch size |

`db_loader/` is the only code that writes there. It validates every payload against the output
contract (`db_loader/contract.py`: types, Q2 order, error rate, Q1 vs Q3 consistency), uses one
transaction per step, and moves a run `RUNNING → FINALIZED → SUCCESS` (or `FAILED`). Final results
are accepted only if the batch IDs are 1…N without gaps and the totals equal the stored batches.
Example payloads: `templates/`.

## 8. Malformed records

A record is malformed if it does not match the shared line regex. Malformed records are counted,
kept out of Q1–Q3, and **listed** (record number in the whole input + the line as read) in the
`malformed_records` table, the report and the console. Each pipeline looks them up only for a
batch whose count says it has some, so other batches pay nothing extra:

| Pipeline | How it finds which records were malformed |
|---|---|
| Hive | `malformed.hql`: the batch through the same regex table, numbered by byte offset (`ROW_NUMBER`) |
| Pig | `malformed.pig`: the same load and regex as `ingest.pig`, numbered with `RANK` |
| MapReduce | `malformed_map` / `malformed_list` in `mr_tasks.py` |
| MongoDB | the parse aggregation keeps the record number and line on malformed documents |

On the full dataset there is exactly one: record 1,891,715 (`alyssa.p`, the truncated last line of Jul95).

```sql
SELECT record_no, batch_id, raw_line FROM malformed_records WHERE run_id = '<run_id>' ORDER BY record_no;
```

## 9. Checking correctness

* `common/test_vectors.json`: 51 lines (real ones plus deliberately broken ones; 17 are malformed)
  with their exact expected parsed output.
* `tools/reference.py`: the same rules and queries in plain Python — the oracle every engine is
  compared with, row by row.
* Expected results on the full dataset:

| | value |
|---|---|
| records / parsed / malformed | 3,461,613 / 3,461,612 / 1 |
| Q1 rows / Q3 rows | 295 / 1,369 |
| Q2 rank 1 | `/images/NASA-logosmall.gif`: 208,723 requests, 81,510 hosts |
| Q2 rank 20 | `/icons/blank.xbm`: 28,852 requests |

## 10. Repository layout

| Path | What |
|---|---|
| `orchestrator.py` | **the tool**: pipeline choice, batching, runtime, loading |
| `pipelines/base.py`, `pipelines/<name>/` | the pipeline interface and the four pipelines |
| `common/` | shared regexes, reference parser, 51 test vectors |
| `docs/PARSING_RULES.md` | the parsing and query rules all pipelines follow |
| `db_loader/`, `schema/`, `templates/` | the loader and output contract, the PostgreSQL schema, example payloads |
| `report.py` | reporting module (terminal) |
| `ui/`, `demo.py`, `DEMO.md` | web console, demo launcher, demo guide |
| `tools/reference.py` | reference results and `--compare` |
| `data/`, `work/` | dataset and run artefacts (not committed) |

## 11. Troubleshooting

| Symptom | Fix |
|---|---|
| `python: command not found` | open Ubuntu (not PowerShell); the environment comes from `/etc/profile.d/nasa.sh` |
| Hive run fails at once / beeline cannot connect | HiveServer2 is still starting (wait 30–60 s) or stopped: `sudo systemctl restart hiveserver2`, log in `/opt/nasa/hive/logs/` |
| `OutOfMemoryError` in a Hive run | HiveServer2 must run with `-Xmx4G` (set in its systemd service) |
| PostgreSQL / Hive answers but behaves strangely | a Docker container may hold port 5432 or 10000 (WSL shares Docker Desktop’s network): `docker stop nasa-postgres nasa-hive` |
| Pig/MapReduce `EPERM` on `/mnt/d` | the `[automount] metadata` option is missing in `/etc/wsl.conf` |
| `report.py` says no `malformed_records` table | the database uses an older schema: reload `schema/postgres_schema.sql` |
| Service status | `systemctl status postgresql mongod hiveserver2` |

## 12. Adding a pipeline

1. Create `pipelines/<name>/runner.py` with a class that subclasses `PipelineRunner` (see the
   docstring in `pipelines/base.py`); add it to `RUNNERS` in `orchestrator.py`.
2. Parse **inside your engine** with the shared regexes (`python common/parser.py` prints them
   escaped for your language).
3. Check against the reference:
   ```bash
   python tools/reference.py
   python orchestrator.py -p <name> --dry-run
   python tools/reference.py --compare work/<run_id>/final_results.json
   ```
