# pincode-pipeline

A monthly batch pipeline for the India Post office / pincode directory, packaged so anyone
can run it on their own machine with Docker.

The raw file is captured by hand outside this pipeline and dropped into `data/stage/`.
From there the pipeline is one step: Spark parses the file, checks every record against a
data contract, and loads Postgres. Airflow schedules it once a month.

```
data/stage/india_post_all.txt
        │   (Airflow waits for it)
        ▼
  Spark: parse → validate against contracts/post_office.yaml → load
        │
        ▼
Postgres  pincode.post_office       the target table
          pincode.district_log      one row per district block: ok / api_error / unclosed ...
          pincode.rejected_office   records that broke an error rule, with the reasons
data/reports/<YYYY-MM>/run_summary_<run>.json
```

## Stack

| Service | What it is | URL on your machine |
|---|---|---|
| `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor` | Airflow 3.1 (LocalExecutor) | http://localhost:8080 |
| `spark-master`, `spark-worker` | Spark 4.0 standalone cluster | http://localhost:8081 |
| `postgres` | Postgres 16: Airflow metadata db + `pincode` target db | `localhost:5433` |

All Airflow and Spark services use one image (`docker/Dockerfile`), so the Spark driver
(which runs inside the Airflow scheduler) and the executors always have the same Java,
Python and Spark versions. It builds on amd64 and arm64 (Apple Silicon).

## Quick start

Needs Docker with Compose v2 and about 4 GB of free memory for Docker.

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

Then look at the result:

```bash
docker compose exec postgres psql -U pincode -d pincode -c \
  "select status, count(*) from pincode.district_log group by 1"
cat data/reports/*/run_summary_*.json
```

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

Each run loads one **snapshot month** (the month of the run, in the DAG's timezone).
Re-running a month replaces that month's rows in all three tables, so reruns are safe.
A manual run can set `snapshot_month` (`YYYY-MM`) and turn off `archive_after_load`
in the trigger form.

DAG: `wait_for_raw_file → prepare_run → ensure_schema → parse_validate_load → archive_raw_file`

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
* Fields in the source that the contract does not list are kept in `raw_record` (jsonb)
  and counted under `fields_not_in_contract` in the run report, so you can promote them later.
* **Quality gates** (`quality_gates:` in the contract) are checked before anything is written:
  at least `min_records` valid rows, at most `max_rejected_ratio` rejected (1% by default), and
  optionally fail when any district is unclosed. A failed gate fails the Airflow task, writes
  the report, and leaves the database untouched.

The table schema is explicit in `sql/001_schema.sql`. A test fails if the contract and the
`pincode.post_office` columns drift apart, so change both together.

## Tables

`pincode.post_office`: one row per office record per district block per snapshot month.
Columns: `snapshot_month`, `run_id`, `source_file`, `state_name`, `district_name`, `block_seq`,
`source_line_no`, `record_index`, the contract fields, `contract_warnings`, `raw_record`, `loaded_at`.

`pincode.district_log`: one row per district block (`status` is `ok`, `api_error`, `no_payload`,
`unclosed`) plus one row per `structure_issue`, with line numbers, the api error text and
record counts (found / loaded / rejected).

`pincode.rejected_office`: rejected records with their reasons and the raw record text.

Connect from your machine with `psql -h localhost -p 5433 -U pincode pincode` (password from `.env`).

## Configuration

Everything is in `.env` (see `.env.example`): logins and database names, the cron schedule and
timezone, the raw file name, how long to wait for the file, and Spark worker/driver/executor memory.

## Tests

```bash
docker compose run --rm --no-deps -v ./tests:/opt/pipeline/tests -w /opt/pipeline \
  airflow-scheduler bash -c "pytest -q -p no:cacheprovider tests"
```

They cover the block parser (truncated files, stray lines, CRLF/BOM, names with quotes),
the contract loader, the contract ↔ table schema match, and a Spark dry run of the sample,
including a quality gate that stops the run.

## Layout

```
dags/pincode_monthly.py          Airflow DAG
jobs/parse_validate_load.py      the Spark job (runnable on its own with spark-submit, has --dry-run)
src/pincode_pipeline/            parser, contract loader, contract → Spark expressions, db helpers
contracts/post_office.yaml       the data contract
sql/001_schema.sql               target schema (re-runnable)
docker/                          image and Postgres init script
data/stage|archive|reports       your data (git-ignored); data/sample has the synthetic file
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
* **Start over**: `docker compose down -v` removes the containers and the Postgres volume.
