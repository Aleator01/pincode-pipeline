"""Spark job: parse the raw capture file, validate it against the data contract, load Hive.

    spark-submit jobs/parse_validate_load.py \
        --input /opt/pipeline/data/stage/india_post_all.txt \
        --snapshot-month 2026-12 --run-id manual-1 \
        --contract /opt/pipeline/contracts/post_office.yaml \
        --schema /opt/pipeline/sql/001_hive_schema.sql \
        --report-dir /opt/pipeline/data/reports

Hive settings (metastore URI, warehouse dir) come from spark-submit --conf, see the DAG.

One step, no intermediate layers:
  1. read the file as lines (payload lines can be many MB; Spark keeps them on the executors)
  2. send only the first few KB of each line to the driver and work out the
     state / district blocks there (pincode_pipeline.raw_format)
  3. parse the payload lines of closed blocks, explode the office records
  4. type and check every record against contracts/post_office.yaml
  5. check the run-level quality gates; stop here if one fails (nothing is written)
  6. create the Hive tables if needed, overwrite this snapshot month's partition of
     pincode.post_office, pincode.rejected_office and pincode.district_log,
     and write a JSON run report
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

from pincode_pipeline import hive, raw_format
from pincode_pipeline.contract import load_contract
from pincode_pipeline.spark_contract import apply_contract, unknown_keys

PAYLOAD_SCHEMA = "struct<data:array<string>,success:boolean,message:string,error:string>"
LOW_33_BITS = (1 << 33) - 1


class GateFailed(RuntimeError):
    pass


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True)
    p.add_argument("--snapshot-month", required=True, help="YYYY-MM")
    p.add_argument("--run-id", required=True)
    p.add_argument("--contract", required=True)
    p.add_argument("--schema", help="Hive DDL file (required unless --dry-run)")
    p.add_argument("--report-dir", required=True)
    p.add_argument("--dry-run", action="store_true", help="parse and validate, write the report, skip Hive")
    return p.parse_args(argv)


def read_lines(spark, path):
    """Lines with a file-order key. JVM only: no Python touches the multi-MB lines."""
    df = spark.read.option("wholetext", False).text(path)
    return df.select(
        F.input_file_block_start().alias("blk"),
        F.monotonically_increasing_id().bitwiseAND(F.lit(LOW_33_BITS)).alias("pos"),
        F.col("value"),
    )


def number_lines(heads):
    """Sort the collected heads into file order and give them 1-based line numbers."""
    ordered = sorted(heads, key=lambda r: (r["blk"], r["pos"]))
    keys = [(r["blk"], r["pos"]) for r in ordered]
    if len(set(keys)) != len(keys):
        raise RuntimeError("could not establish a unique line order for the input file")
    return [(i + 1, r["blk"], r["pos"], r["head"]) for i, r in enumerate(ordered)]


def main(argv=None) -> int:
    args = parse_args(argv)
    month_key = dt.datetime.strptime(args.snapshot_month, "%Y-%m").strftime("%Y-%m")
    if not args.dry_run and not args.schema:
        raise SystemExit("--schema is required unless --dry-run")
    contract = load_contract(args.contract)
    source_file = Path(args.input).name

    spark = (SparkSession.builder.appName(f"pincode-parse-validate-load-{args.run_id}")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # 1-2. structure
    lines = read_lines(spark, args.input).persist(StorageLevel.MEMORY_AND_DISK)
    heads = lines.select("blk", "pos", F.substring("value", 1, raw_format.HEAD_CHARS).alias("head")).collect()
    numbered = number_lines(heads)
    structure = raw_format.assign_blocks((ln, head) for ln, _, _, head in numbered)
    key_by_line = {ln: (blk, pos) for ln, blk, pos, _ in numbered}
    print(f"[structure] lines={len(numbered)} states={structure.states_seen} "
          f"district_blocks={len(structure.blocks)} structure_issues={len(structure.issues)}")

    # 3. payload lines of every block (unclosed ones are counted but never loaded)
    block_meta = {b.block_seq: b for b in structure.blocks}
    resp_rows = [(*key_by_line[ln], ln, seq) for ln, seq in structure.response_line_map(closed_only=False)]
    resp_schema = "blk long, pos long, source_line_no long, block_seq int"
    resp_df = spark.createDataFrame(resp_rows, resp_schema)
    payload = (lines.join(F.broadcast(resp_df), ["blk", "pos"])
               .select("source_line_no", "block_seq",
                       F.from_json(F.regexp_replace("value", r"^\s*[0-9a-fA-F]+:", ""), PAYLOAD_SCHEMA).alias("p"))
               .where(F.col("p.data").isNotNull()))

    records = payload.select("source_line_no", "block_seq",
                             F.posexplode("p.data").alias("record_index", "record_json"))
    records = records.withColumn("rec", F.from_json("record_json", "map<string,string>"))

    blocks_df = spark.createDataFrame(
        [(b.block_seq, b.state_name, b.district_name, b.closed) for b in structure.blocks] or [(0, None, None, False)],
        "block_seq int, state_name string, district_name string, closed boolean")
    records = records.join(F.broadcast(blocks_df), "block_seq")

    # 4. contract
    checked = apply_contract(records, contract)
    checked = checked.withColumn(
        "errors", F.when(F.col("rec").isNull(), F.array(F.lit("record:not_an_object"))).otherwise(F.col("errors")))
    checked = checked.withColumn("unknown_keys", F.when(F.col("rec").isNotNull(), unknown_keys(checked, contract)))
    checked = checked.persist(StorageLevel.MEMORY_AND_DISK)

    closed = checked.where("closed")
    valid = closed.where(F.size("errors") == 0)
    rejected = closed.where(F.size("errors") > 0)

    per_block = {r["block_seq"]: r for r in checked.groupBy("block_seq").agg(
        F.count("*").alias("found"),
        F.sum(F.when(F.size("errors") == 0, 1).otherwise(0)).alias("ok"),
        F.sum(F.when(F.size("errors") > 0, 1).otherwise(0)).alias("bad"),
    ).collect()}
    payload_lines = Counter(r["block_seq"] for r in payload.select("block_seq").collect())

    n_valid = valid.count()
    n_rejected = rejected.count()
    n_unclosed_records = checked.where(~F.col("closed")).count()
    error_counts = dict(rejected.select(F.explode("errors").alias("e")).groupBy("e").count().collect())
    warning_counts = dict(valid.select(F.explode("warnings").alias("w")).groupBy("w").count().collect())
    unknown_counts = dict(closed.select(F.explode("unknown_keys").alias("k")).groupBy("k").count().collect())

    # district log rows
    log_rows = []
    for b in structure.blocks:
        counts = per_block.get(b.block_seq)
        note = b.note
        if b.unrecognized_lines:
            note = (note + "; " if note else "") + f"{b.unrecognized_lines} unrecognized line(s)"
        found = counts["found"] if counts else 0
        log_rows.append((b.block_seq, b.state_name, b.district_name, b.start_line, b.end_line, b.status,
                         "; ".join(b.api_errors) or None, payload_lines.get(b.block_seq, 0), found,
                         (counts["ok"] if counts else 0) if b.closed else 0,
                         (counts["bad"] if counts else 0) if b.closed else 0, note))
    for i in structure.issues:
        log_rows.append((None, i.state_name, None, i.line_no, i.line_no, raw_format.STRUCTURE_ISSUE,
                         None, None, None, None, None, f"{i.kind}: {i.detail}"))
    status_counts = Counter(r[5] for r in log_rows)

    # 5. gates
    total_closed = n_valid + n_rejected
    reject_ratio = (n_rejected / total_closed) if total_closed else 0.0
    gate_failures = []
    if n_valid < contract.gates.min_records:
        gate_failures.append(f"valid records {n_valid} < min_records {contract.gates.min_records}")
    if reject_ratio > contract.gates.max_rejected_ratio:
        gate_failures.append(f"rejected ratio {reject_ratio:.4%} > max_rejected_ratio "
                             f"{contract.gates.max_rejected_ratio:.4%}")
    if contract.gates.fail_on_unclosed_blocks and status_counts.get(raw_format.UNCLOSED):
        gate_failures.append(f"{status_counts[raw_format.UNCLOSED]} unclosed district block(s)")

    report = {
        "run_id": args.run_id,
        "snapshot_month": month_key,
        "source_file": args.input,
        "contract": {"name": contract.name, "version": contract.version},
        "lines": len(numbered),
        "states": structure.states_seen,
        "district_blocks": len(structure.blocks),
        "district_status": dict(status_counts),
        "records_loaded": n_valid,
        "records_rejected": n_rejected,
        "records_in_unclosed_blocks_not_loaded": n_unclosed_records,
        "rejected_ratio": round(reject_ratio, 6),
        "rejection_reasons": error_counts,
        "warnings": warning_counts,
        "fields_not_in_contract": unknown_counts,
        "quality_gates": {"passed": not gate_failures, "failures": gate_failures},
        "written_to_hive": False,
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
    }

    def write_report():
        out = Path(args.report_dir) / month_key
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"run_summary_{args.run_id}.json".replace(":", "-").replace("+", "-")
        path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        print(f"[report] {path}")
        print(json.dumps(report, indent=2, default=str))

    if gate_failures:
        write_report()
        raise GateFailed("quality gate(s) failed, nothing written: " + "; ".join(gate_failures))

    if args.dry_run:
        write_report()
        return 0

    # 6. load: overwrite this month's partition of each Hive table
    now = F.current_timestamp()
    meta = [F.lit(args.run_id).alias("run_id"), F.lit(source_file).alias("source_file")]
    post_office = valid.select(
        *meta, "state_name", "district_name", "block_seq", "source_line_no", "record_index",
        *contract.field_names,
        F.when(F.size("warnings") > 0, F.array_join("warnings", "; ")).alias("contract_warnings"),
        F.col("record_json").alias("raw_record"),
        now.alias("loaded_at"),
    )
    rejected_out = rejected.select(
        *meta, "state_name", "district_name", "block_seq", "source_line_no", "record_index",
        F.array_join("errors", "; ").alias("errors"), F.col("record_json").alias("raw_record"),
        now.alias("rejected_at"),
    )
    log_df = spark.createDataFrame(log_rows, (
        "block_seq int, state_name string, district_name string, start_line long, end_line long, "
        "status string, api_error string, response_lines int, records_found int, records_loaded int, "
        "records_rejected int, note string")).select(*meta, "*", now.alias("logged_at"))

    hive.ensure_schema(spark, args.schema)
    hive.overwrite_month(post_office, "pincode.post_office", month_key)
    hive.overwrite_month(rejected_out, "pincode.rejected_office", month_key)
    hive.overwrite_month(log_df, "pincode.district_log", month_key)

    report["written_to_hive"] = True
    write_report()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except GateFailed as exc:
        print(f"[gate] {exc}", file=sys.stderr)
        sys.exit(2)
