"""End-to-end checks of the Spark job on the synthetic sample: dry run, quality gate, Hive load."""
import json
from pathlib import Path

import pytest
import yaml

pyspark = pytest.importorskip("pyspark")

import parse_validate_load as job  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample" / "india_post_sample.txt"
CONTRACT = ROOT / "contracts" / "post_office.yaml"


SCHEMA = ROOT / "sql" / "001_hive_schema.sql"


def _run(tmp_path, contract=CONTRACT, run_id="t1", month="2026-12", dry_run=True):
    args = ["--input", str(SAMPLE), "--snapshot-month", month, "--run-id", run_id,
            "--contract", str(contract), "--report-dir", str(tmp_path)]
    args += ["--dry-run"] if dry_run else ["--schema", str(SCHEMA)]
    rc = job.main(args)
    report = json.loads((tmp_path / month / f"run_summary_{run_id}.json").read_text())
    return rc, report


def test_sample_dry_run(spark, tmp_path):
    rc, r = _run(tmp_path)
    assert rc == 0
    assert r["district_blocks"] == 7
    assert r["district_status"] == {"ok": 5, "api_error": 1, "unclosed": 1, "structure_issue": 1}
    assert r["records_loaded"] == 159
    assert r["records_rejected"] == 1
    assert r["rejection_reasons"] == {"pincode:range[100000,999999]": 1}
    assert r["warnings"] == {"email_id:regex": 1}
    assert r["records_in_unclosed_blocks_not_loaded"] == 8
    assert set(r["fields_not_in_contract"]) == {"division_name", "region_name", "circle_name"}
    assert r["quality_gates"]["passed"] is True


def test_quality_gate_stops_the_run(spark, tmp_path):
    doc = yaml.safe_load(CONTRACT.read_text())
    doc["quality_gates"]["max_rejected_ratio"] = 0.0
    strict = tmp_path / "strict.yaml"
    strict.write_text(yaml.safe_dump(doc))
    with pytest.raises(job.GateFailed, match="rejected ratio"):
        _run(tmp_path, contract=strict, run_id="t2")
    report = json.loads((tmp_path / "2026-12" / "run_summary_t2.json").read_text())
    assert report["quality_gates"]["passed"] is False
    assert report["written_to_hive"] is False


def test_load_into_hive_and_rerun_replaces_the_month(spark, tmp_path):
    rc, r = _run(tmp_path, run_id="load1", dry_run=False)
    assert rc == 0 and r["written_to_hive"] is True
    _run(tmp_path, run_id="load2", dry_run=False)                 # same month again
    _run(tmp_path, run_id="load3", month="2026-11", dry_run=False)

    rows = {r["snapshot_month"]: (r["n"], r["runs"]) for r in spark.sql(
        "SELECT snapshot_month, count(*) n, collect_set(run_id) runs FROM pincode.post_office GROUP BY 1").collect()}
    assert rows == {"2026-12": (159, ["load2"]), "2026-11": (159, ["load3"])}

    office = spark.sql("SELECT * FROM pincode.post_office WHERE snapshot_month='2026-12' AND office_id=22000001").first()
    assert office["pincode"] == 682551 and office["closed_date"] is None
    assert str(office["valid_to"]) == "9999-12-31" and office["hro_name"] is None
    assert json.loads(office["raw_record"])["division_name"] == "Lakshadweep Division"

    statuses = dict(spark.sql("SELECT status, count(*) FROM pincode.district_log "
                              "WHERE snapshot_month='2026-12' GROUP BY 1").collect())
    assert statuses == {"ok": 5, "api_error": 1, "unclosed": 1, "structure_issue": 1}
    rejected = spark.sql("SELECT errors FROM pincode.rejected_office WHERE snapshot_month='2026-12'").collect()
    assert [x["errors"] for x in rejected] == ["pincode:range[100000,999999]"]
