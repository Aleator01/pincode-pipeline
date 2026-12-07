"""Monthly India Post pincode load.

The raw file is captured by hand (outside this pipeline) and dropped into the stage
folder. This DAG waits for it, then parses, validates and loads it in one Spark step.

    wait_for_raw_file -> prepare_run -> parse_validate_load -> archive_raw_file

The Spark step creates the Hive tables if they are missing and overwrites the
snapshot month's partition of each one, so a rerun of a month is safe.

Settings come from environment variables (see .env.example); a manual run can override
the snapshot month and whether the file is archived afterwards.
"""
from __future__ import annotations

import os
import re
import shlex
import shutil
import time
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task

PIPELINE_HOME = Path(os.environ.get("PINCODE_PIPELINE_HOME", "/opt/pipeline"))
STAGE_DIR = Path(os.environ.get("PINCODE_STAGE_DIR", PIPELINE_HOME / "data" / "stage"))
ARCHIVE_DIR = Path(os.environ.get("PINCODE_ARCHIVE_DIR", PIPELINE_HOME / "data" / "archive"))
REPORT_DIR = Path(os.environ.get("PINCODE_REPORT_DIR", PIPELINE_HOME / "data" / "reports"))
RAW_FILENAME = os.environ.get("PINCODE_RAW_FILENAME", "india_post_all.txt")
CONTRACT = PIPELINE_HOME / "contracts" / "post_office.yaml"
HIVE_SCHEMA = PIPELINE_HOME / "sql" / "001_hive_schema.sql"
JOB = PIPELINE_HOME / "jobs" / "parse_validate_load.py"

SCHEDULE = os.environ.get("PINCODE_SCHEDULE", "0 2 1 * *")          # 02:00 on the 1st of every month
TIMEZONE = os.environ.get("PINCODE_TIMEZONE", "Asia/Kolkata")
WAIT_DAYS = float(os.environ.get("PINCODE_WAIT_FOR_FILE_DAYS", "7"))
POKE_SECONDS = int(os.environ.get("PINCODE_POKE_SECONDS", "600"))
SETTLE_SECONDS = int(os.environ.get("PINCODE_FILE_SETTLE_SECONDS", "60"))  # file must be unchanged this long

SPARK_SUBMIT = (
    "spark-submit"
    " --master ${SPARK_MASTER_URL:-spark://spark-master:7077}"
    " --name pincode-parse-validate-load"
    " --conf spark.driver.host=${SPARK_DRIVER_HOST:-airflow-scheduler}"
    " --conf spark.driver.bindAddress=0.0.0.0"
    " --conf spark.driver.memory=${SPARK_DRIVER_MEMORY:-1g}"
    " --conf spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-1g}"
    " --conf spark.log.level=WARN"
    " --conf spark.sql.catalogImplementation=hive"
    " --conf spark.hadoop.hive.metastore.uris=${HIVE_METASTORE_URIS:-thrift://hive-metastore:9083}"
    " --conf spark.sql.warehouse.dir=${PINCODE_WAREHOUSE_DIR:-file:/opt/pipeline/data/warehouse}"
)


@dag(
    dag_id="pincode_monthly",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 1, 1, tz=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["pincode", "spark"],
    params={
        "snapshot_month": Param(None, type=["null", "string"], pattern=r"^\d{4}-\d{2}$",
                                description="YYYY-MM to load as. Empty: the month of the run, in the DAG's timezone."),
        "archive_after_load": Param(True, type="boolean",
                                    description="Move the raw file to data/archive/<month>/ after a successful load."),
    },
    doc_md=__doc__,
)
def pincode_monthly():

    @task.sensor(poke_interval=POKE_SECONDS, timeout=int(WAIT_DAYS * 86400), mode="reschedule")
    def wait_for_raw_file() -> bool:
        path = STAGE_DIR / RAW_FILENAME
        if not path.is_file() or path.stat().st_size == 0:
            print(f"waiting for {path}")
            return False
        age = time.time() - path.stat().st_mtime
        if age < SETTLE_SECONDS:
            print(f"{path} changed {age:.0f}s ago; waiting until it has been still for {SETTLE_SECONDS}s")
            return False
        return True

    @task
    def prepare_run() -> dict:
        ctx = get_current_context()
        dag_run = ctx["dag_run"]
        month = ctx["params"].get("snapshot_month")
        if not month:
            when = dag_run.logical_date or dag_run.run_after
            month = pendulum.instance(when).in_timezone(TIMEZONE).format("YYYY-MM")
        run_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", dag_run.run_id)
        path = STAGE_DIR / RAW_FILENAME
        info = {"input_path": str(path), "snapshot_month": month, "run_id": run_id,
                "size_bytes": path.stat().st_size}
        print(info)
        return info

    run = prepare_run()

    parse_validate_load = BashOperator(
        task_id="parse_validate_load",
        bash_command=(
            f"{SPARK_SUBMIT} {shlex.quote(str(JOB))}"
            " --input {{ ti.xcom_pull(task_ids='prepare_run')['input_path'] }}"
            " --snapshot-month {{ ti.xcom_pull(task_ids='prepare_run')['snapshot_month'] }}"
            " --run-id {{ ti.xcom_pull(task_ids='prepare_run')['run_id'] }}"
            f" --contract {shlex.quote(str(CONTRACT))}"
            f" --schema {shlex.quote(str(HIVE_SCHEMA))}"
            f" --report-dir {shlex.quote(str(REPORT_DIR))}"
        ),
        execution_timeout=timedelta(hours=3),
    )

    @task
    def archive_raw_file(info: dict) -> str | None:
        if not get_current_context()["params"].get("archive_after_load", True):
            print("archive_after_load is off; leaving the raw file in the stage folder")
            return None
        src = Path(info["input_path"])
        dest_dir = ARCHIVE_DIR / info["snapshot_month"]
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / src.name
        if dest.exists():
            dest = dest_dir / f"{src.stem}.{info['run_id']}{src.suffix}"
        shutil.move(str(src), dest)
        print(f"archived {src} -> {dest}")
        return str(dest)

    wait_for_raw_file() >> run >> parse_validate_load >> archive_raw_file(run)


pincode_monthly()
