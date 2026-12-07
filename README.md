# pincode-pipeline

A monthly batch pipeline for the India Post office / pincode directory, packaged so anyone
can run it on their own machine with Docker.

The raw file is captured by hand outside this pipeline and dropped into `data/stage/`.
From there the pipeline is one step: Spark parses the file, checks every record against a
data contract, and loads Hive tables. Airflow schedules it once a month.

```
data/stage/india_post_all.txt
        │   (Airflow waits for it)
        ▼
  Spark: parse → validate against contracts/post_office.yaml → load
        │
        ▼
Hive  pincode.post_office       the target table
      pincode.district_log      one row per district block: ok / api_error / unclosed ...
      pincode.rejected_office   records that broke an error rule, with the reasons
      (Parquet files in data/warehouse/, partitioned by snapshot_month)
data/reports/<YYYY-MM>/run_summary_<run>.json
```

## Stack

| Service | What it is | On your machine |
|---|---|---|
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` | Airflow 3.1 (LocalExecutor) | http://localhost:8080 |
| `spark-master`, `spark-worker` | Spark 4.0 standalone cluster | http://localhost:8081 |
| `hive-metastore` | Hive 3.1 metastore: the catalog of databases, tables, partitions | `thrift://hive-metastore:9083` (inside Docker) |
| `hiveserver2` | Hive 3.1 HiveServer2, to query the tables with SQL | `jdbc:hive2://localhost:10000`, UI http://localhost:10002 |
| `postgres` | Postgres 16, only as the backing database for Airflow and the Hive metastore | inside Docker only |

Table data lives as Parquet files under `data/warehouse/` on your machine, so it survives
`docker compose down -v`; the catalog (which tables and partitions exist) lives in Postgres.

All Airflow and Spark services use one image (`docker/Dockerfile`), so the Spark driver
(which runs inside the Airflow scheduler) and the executors always have the same Java,
Python and Spark versions. The Hive services use `docker/hive/Dockerfile`.

Why Hive 3.1 and not 4: Spark's built-in Hive client (2.3) speaks the metastore API that
Hive 3.1 serves; Hive 4 metastores dropped calls it still uses, and the load fails.

## Quick start

Needs Docker with Compose v2 and about 6 GB of free memory for Docker.

```bash
git clone https://github.com/Aleator01/pincode-pipeline.git
cd pincode-pipeline
cp .env.example .env
# Linux only: let the containers write ./data as you
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env

docker compose up -d --build        # first build takes a few minutes
```

Open http://localhost:8080 and sign in with `admin` / `admin` (change it in `.env`).
The `pincode_monthly` DAG is there and switched on.

### Try it with the synthetic sample

```bash
cp data/sample/india_post_sample.txt data/stage/india_post_all.txt
```

The DAG's run for the current month picks the file up at its next check (every 10 minutes),
or trigger it yourself: in the UI press ▶ on `pincode_monthly`, or

```bash
docker compose exec airflow-scheduler airflow dags trigger pincode_monthly
```

Then query the result with Hive:

```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/ -e "
  show partitions pincode.post_office;
  select status, count(*) from pincode.district_log group by status;
  select office_id, office_name, pincode, district_name from pincode.post_office limit 5;"
cat data/reports/*/run_summary_*.json
```

Any JDBC client (DBeaver, etc.) can connect to `jdbc:hive2://localhost:10000/` too.
HiveServer2 takes a minute or two to accept connections after `docker compose up`.

The sample is made up (no real contact data) and is built to exercise the edge cases:
an empty district with an `api_error`, the same offices under two districts, a district
name that differs only by case and a trailing space, one record with a 5-digit pincode
(rejected), one bad email (warning), fields the contract does not list yet, and a last
district that was never closed. `scripts/make_sample.py` regenerates it.

## Monthly use

1. Capture the data as usual and save it as `data/stage/india_post_all.txt`
   (the name is `PINCODE_RAW_FILENAME` in `.env`).
2. At 02:00 on the 1st (Asia/Kolkata) the run starts and waits up to 7 days for the file.
   It only takes the file once it has not changed for a minute, so a slow copy is not read half-written.
3. After a successful load the file moves to `data/archive/<YYYY-MM>/`.

Each run loads one **snapshot month** (`YYYY-MM`, the month of the run in the DAG's timezone),
which is the partition `snapshot_month=YYYY-MM` of every table. Re-running a month overwrites
that partition in all three tables, so reruns are safe; other months are untouched.
A manual run can set `snapshot_month` and turn off `archive_after_load` in the trigger form.

DAG: `wait_for_raw_file → prepare_run → parse_validate_load → archive_raw_file`

## The raw file format

Line oriented "pseudo JSON":

```
-2:{"state_name":"Goa",[                 opens a state
-1:{"district_name":"NORTH GOA",[        opens a district
0:{"a":"$@1","f":"","b":"..."}           framework line, ignored
1:{"data":[{...office...},...],"success":true,"message":"...","error":null}   the records
3:{"api_error":"..."}                    optional: why the district came back empty / with an error
]}                                       closes the district, then (again) the state
```

How the parser (`src/pincode_pipeline/raw_format.py`, used by `jobs/parse_validate_load.py`) treats it:

* **Huge lines are fine.** The `1:` lines can be many MB. Only the first 4 KB of each line
  goes to the Spark driver to work out the state/district blocks; the full lines are parsed
  on the executors.
* **Names are kept exactly as written**, including case and spaces. Nothing is deduplicated:
  an office listed under two districts is two rows.
* **Nothing is guessed.** A district that is never closed (the file stops, or a new block
  starts first) is logged as `unclosed` and its records are **not** loaded. Lines outside any
  district, stray `]}` and unclosed states are logged as `structure_issue`.
* A district with an `api_error` is logged as `api_error`; any records it did return are still loaded.

## Data contract

`contracts/post_office.yaml` is the contract for one office record. It lists every field
with its type (`string`, `int`, `bigint`, `boolean`, `date`), whether it may be null, values
that mean null (for example `0001-01-01T00:00:00Z` for "not closed"), and rules:

| Rule | Example |
|---|---|
| `range` | `pincode` between 100000 and 999999 (6 digits) |
| `regex` | `email_id` looks like an email, `working_hours_*` look like `HH:MM[:SS]` |
| `allowed` | a fixed list of values |
| `max_length` | `office_name` at most 200 characters |

* A value that does not cast to its type, a missing required value (`office_id`,
  `office_name`, `pincode`), or a broken `error` rule **rejects the record** into
  `pincode.rejected_office` with the reasons (for example `pincode:range[100000,999999]`).
* A broken `warn` rule keeps the record and is noted in `contract_warnings` and the run report.
* Fields in the source that the contract does not list are kept in `raw_record` (the full
  record as JSON) and counted under `fields_not_in_contract` in the run report, so you can
  promote them later.
* **Quality gates** (`quality_gates:` in the contract) are checked before anything is written:
  at least `min_records` valid rows, at most `max_rejected_ratio` rejected (1% by default), and
  optionally fail when any district is unclosed. A failed gate fails the Airflow task, writes
  the report, and leaves the tables untouched.

Hive does not enforce NOT NULL or CHECK constraints, so the contract is where those rules live.

## Schema

The Hive DDL is explicit in `sql/001_hive_schema.sql`; the Spark job runs it (it is
re-runnable) before each load. All three tables are `EXTERNAL`, `STORED AS PARQUET`,
`PARTITIONED BY (snapshot_month STRING)`, under `data/warehouse/pincode.db/`. Being external,
dropping a table keeps its files. A test fails if the contract and the `pincode.post_office`
columns drift apart, so change both together.

`pincode.post_office`: one row per office record per district block. Columns: `run_id`,
`source_file`, `state_name`, `district_name`, `block_seq`, `source_line_no`, `record_index`,
the contract fields, `contract_warnings`, `raw_record`, `loaded_at`, partition `snapshot_month`.

`pincode.district_log`: one row per district block (`status` is `ok`, `api_error`, `no_payload`,
`unclosed`) plus one row per `structure_issue`, with line numbers, the api error text and
record counts (found / loaded / rejected).

`pincode.rejected_office`: rejected records with their reasons and the raw record text.

## Configuration

Everything is in `.env` (see `.env.example`): logins and metadata database names, the cron
schedule and timezone, the raw file name, how long to wait for the file, and Spark
worker/driver/executor memory.

## Tests

```bash
docker compose run --rm --no-deps -v ./tests:/opt/pipeline/tests -w /opt/pipeline \
  airflow-scheduler bash -c "pytest -q -p no:cacheprovider tests"
```

They cover the block parser (truncated files, stray lines, CRLF/BOM, names with quotes),
the contract loader, the contract ↔ Hive schema match, a Spark dry run of the sample, a
quality gate that stops the run, and a real load into Hive tables (with a throwaway local
metastore) including a rerun that replaces the month.

## Layout

```
dags/pincode_monthly.py          Airflow DAG
jobs/parse_validate_load.py      the Spark job (runnable on its own with spark-submit, has --dry-run)
src/pincode_pipeline/            parser, contract loader, contract → Spark expressions, Hive helpers
contracts/post_office.yaml       the data contract
sql/001_hive_schema.sql          Hive schema (re-runnable)
docker/                          pipeline image, Hive image, Postgres init script
data/stage|archive|reports       your data (git-ignored); data/sample has the synthetic file
data/warehouse                   Hive table files (git-ignored)
scripts/make_sample.py           regenerates the sample
tests/
```

## Troubleshooting

* **Permission denied writing `data/`** on Linux: set `AIRFLOW_UID` in `.env` to `id -u`, then
  `docker compose up -d`.
* **The task waits forever**: the file name must match `PINCODE_RAW_FILENAME`, and the file must
  have been unchanged for 60 seconds.
* **Quality gate failed**: read `data/reports/<month>/run_summary_*.json`; `rejection_reasons`
  says which rules failed and how often. Fix the contract or the data, then clear the task in Airflow.
* **beeline: connection refused**: HiveServer2 is still starting; give it a minute.
* **Start over**: `docker compose down -v` removes the containers and the metadata database.
  Also delete `data/warehouse/pincode.db` if you want the table files gone.
