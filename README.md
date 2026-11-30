# Multi-Pipeline ETL for NASA HTTP Logs (DAS 839)

The same ETL and the same three queries, run on one of **MapReduce, Pig, Hive or MongoDB**, with the results loaded into PostgreSQL.

## Files

| path | what |
|---|---|
| `orchestrator.py` | **the tool**: pick a pipeline, batch the input, time the run, load the results |
| `pipelines/base.py` | the interface every pipeline implements (`prepare / ingest_batch / finalize / cleanup`) |
| `docs/PARSING_RULES.md` | **the rules all pipelines must follow**. Read this first |
| `common/*.regex` | the two shared regexes (line, request) |
| `common/parser.py` | the same rules in Python + regex escaping helper |
| `common/test_vectors.json` | 51 sample lines with the correct parsed output |
| `tools/reference.py` | correct Q1/Q2/Q3 in plain Python, and `--compare` to check a run against it |
| `db_loader/`, `schema/`, `templates/` | the only code that writes to PostgreSQL; the DB schema; example payloads |
| `pipelines/<name>/` | one folder per pipeline: `runner.py` + the engine's scripts |

## Setup

```bash
pip install -r requirements.txt
# dataset (not committed): put both files in ./data, .gz is fine
#   https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
#   https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz
psql -U nasa -d nasa_etl -f schema/postgres_schema.sql
# DB connection: NASA_DB_HOST / NASA_DB_PORT / NASA_DB_USER / NASA_DB_PASSWORD / NASA_DB_NAME
```

## Run

```bash
python orchestrator.py                       # menu to choose the pipeline
python orchestrator.py -p hive -b 100000     # same batch size for every pipeline in an experiment
python orchestrator.py -p pig --dry-run      # without PostgreSQL (validates + writes JSON)
```

### MapReduce pipeline (`pipelines/mapreduce/`)

Hadoop Streaming jobs with Python map/reduce functions (`mr_tasks.py`); `runner.py` starts them.
Needs Java 8-17, Apache Hadoop 3.x and python3. Local mode needs no cluster, HDFS or YARN.

```bash
export JAVA_HOME=/path/to/jdk-17
export HADOOP_HOME=~/tools/hadoop-3.4.1            # tarball from archive.apache.org/dist/hadoop/common/
export PATH=$HADOOP_HOME/bin:$JAVA_HOME/bin:$PATH

python pipelines/mapreduce/runner.py --test        # parsing on the 51 test vectors (real Hadoop job)
python orchestrator.py -p mapreduce -b 500000      # full run
```

* ingest: one map-only job per batch parses the raw lines in the mappers and counts
  records / parsed / malformed with Hadoop counters.
* finalize: Q1, Q2 and Q3 run as MapReduce jobs over every staged batch at the same time;
  Q2 ends with a single-reducer job that picks the global top 20.
* Options (`--opt key=value`): `mr_mode=local|cluster`, `reducers=N`, `local_tasks=N`,
  `parallel_queries=0`, `hadoop_bin=...`, `streaming_jar=...`, `keep_mr_output=1`
  (details in the docstring of `pipelines/mapreduce/runner.py`).

### PostgreSQL and Hive with Docker (`pipelines/hive/`)

Neither has to be installed: both run in Docker (tested on Windows with Docker Desktop). Run every command **from the repository root** (PowerShell): Hive reads the batch files from `./work`, which is shared with its container.

One-time setup:

```powershell
# PostgreSQL: user/password nasa/nasa, database nasa_etl (= the db_loader defaults)
docker run -d --name nasa-postgres -p 5432:5432 -e POSTGRES_USER=nasa -e POSTGRES_PASSWORD=nasa -e POSTGRES_DB=nasa_etl postgres:16
# load the schema (wait ~10 s first). Re-running it DELETES every stored run.
Get-Content schema\postgres_schema.sql | docker exec -i nasa-postgres psql -U nasa -d nasa_etl
```

Every session (Docker Desktop must show "Engine running"):

```powershell
docker start nasa-postgres
# Hive 4. Always (re)create it: after a reboot `docker start` fails ("HiveServer2 running as
# process 7") and Hive keeps nothing between runs anyway. -Xmx4G is required: the default
# 1 GB runs out of memory on the full dataset.
docker rm -f nasa-hive
docker run -d --name nasa-hive -p 10000:10000 -p 10002:10002 -e SERVICE_NAME=hiveserver2 -e SERVICE_OPTS=-Xmx4G -v "${PWD}/work:/work" apache/hive:4.0.1
# ready after ~30-60 s, when this prints a table with 1:
docker exec nasa-hive beeline -u jdbc:hive2://localhost:10000/ -e "select 1"
```

Run:

```powershell
python pipelines/hive/runner.py --test            # 51 test vectors through the real HiveQL + Q1/Q2/Q3 vs reference (~1 min)
python orchestrator.py -p hive -b 100000 --dry-run  # full run without PostgreSQL (~4 min)
python orchestrator.py -p hive -b 100000          # full run, stored in PostgreSQL (~4 min)
```

* ingest (`ingest.hql`): an external `RegexSerDe` table over the untouched batch file applies
  regex 1 (a non-matching line becomes an all-NULL row = malformed); one multi-insert writes the
  parsed records (ORC, one partition per batch) and the batch's counts in a single pass.
* `malformed.hql`: only for a batch whose count says it has malformed lines, reads the batch
  again through the same regex and lists which records they were (number + text). Batches
  without malformed lines pay nothing for this.
* finalize (`finalize.hql`): Q1, Q2 and Q3 in HiveQL over every staged batch.
* Options (`--opt key=value`) and other ways to reach Hive (`beeline` on PATH, `hive -f`):
  docstring of `pipelines/hive/runner.py`. A failed step's output is in `work/<run_id>/hive/scripts/*.log`.

Checks and direct database access:

```powershell
python tools/reference.py                                              # expected results -> work/reference.json (once)
python tools/reference.py --compare work/<run_id>/final_results.json   # must print IDENTICAL
python -m db_loader validate work/<run_id>/final_results.json          # contract check, no DB needed
docker exec -it nasa-postgres psql -U nasa -d nasa_etl                 # e.g. SELECT * FROM v_run_summary;
```

### Malformed records

A record is malformed if it does not match the shared line regex (`docs/PARSING_RULES.md` section 5). Besides the count, a pipeline may report **which** records were malformed: `BatchCounts(..., malformed_records=(MalformedRecord(record_no, line), ...))` in `ingest_batch`, where `record_no` is the record's position in the whole input (`batch.first_record_no + line_in_batch - 1`) and `line` its text. The orchestrator passes the list in the `batch_stats` payload, the loader checks that it is complete (one entry per malformed record) and stores it in the `malformed_records` table, and `report.py` lists them. All four pipelines report them, and each looks them up only for a batch whose count says it has malformed records, so other batches pay nothing extra:

| Pipeline | How it finds which records were malformed |
|---|---|
| Hive | `malformed.hql`: the batch file through the same regex table, numbered by byte offset (`ROW_NUMBER`) |
| Pig | `malformed.pig`: the same load and regex as `ingest.pig`, numbered with `RANK` (input order) |
| MapReduce | `malformed_map` / `malformed_list` in `mr_tasks.py`: each mapper numbers the lines of its split, one reducer adds the line counts of the earlier splits |
| MongoDB | the parse aggregation keeps the record number and raw line on malformed documents only; they are read back sorted by record number |

The `--test` of the MongoDB, MapReduce and Hive runners checks the 17 malformed test vectors are listed with the right record number and text (Pig has no `--test`). A pipeline that does not report them still works (the report then says so).

```sql
SELECT record_no, batch_id, raw_line FROM malformed_records WHERE run_id = '<run_id>' ORDER BY record_no;
```

On the full dataset there is exactly one: record 1,891,715 (`alyssa.p`, the truncated last line of Jul95).

### Demo console (`ui/`) and `demo.py`

**For the live demo and the video, follow [DEMO.md](DEMO.md)** and start with `python demo.py`:
it asks who is presenting, checks the machine, then opens the console below or runs a guided
check → run → report → comparison in the terminal.

The console is a local web page. Every member runs it on their own machine:

```bash
# from a terminal in which your pipeline already works (JAVA_HOME, HADOOP_HOME, PIG_HOME,
# Docker for Hive, MongoDB ...) and with the NASA_DB_* variables set:
python ui/server.py          # opens http://127.0.0.1:8765
```

Pick your member at the top right; the left column lists your demo steps and ticks them off.

| Tab | What it shows |
|---|---|
| Setup | what this machine has: Python, dataset, PostgreSQL, and each engine |
| Correctness | the 51 test vectors through any pipeline(s), compared with `tools/reference.py` |
| Run | starts `orchestrator.py` (pipeline, batch size, input, dry run); live batches, timer, Stop |
| Results | the stored report of any run (the same data as `report.py`), charts, reference check |
| Compare | latest run of every pipeline (runtime + identical-results check), or any two runs |
| Database | tables, columns, constraints and row counts of the reporting database |

Standard library only (plus psycopg2 from `requirements.txt`), no internet needed. It runs the
same commands as the terminal and only reads the database; it never computes results itself.

### Reporting

```bash
python report.py                 # latest successful run: header, batches, Q1/Q2/Q3
python report.py --pipeline mapreduce --rows all
python report.py --list          # every run
python report.py --compare       # latest run of each pipeline side by side + identical-results check
```

## Adding your pipeline

1. Create `pipelines/<name>/runner.py` with a class that subclasses `PipelineRunner` (see the docstring in `pipelines/base.py`). It is already listed in `RUNNERS` in `orchestrator.py`.
2. Parse **inside your engine** with the shared regexes (`python common/parser.py` prints them escaped for your language).
3. Check against the reference:
   ```bash
   python tools/reference.py
   python orchestrator.py -p <name> --dry-run
   python tools/reference.py --compare work/<run_id>/final_results.json
   ```
