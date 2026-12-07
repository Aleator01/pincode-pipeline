"""End-to-end check of the Spark job on the synthetic sample (no database: --dry-run)."""
import json
from pathlib import Path

import pytest
import yaml

pyspark = pytest.importorskip("pyspark")

import parse_validate_load as job  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample" / "india_post_sample.txt"
CONTRACT = ROOT / "contracts" / "post_office.yaml"


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.ui.enabled", "false").config("spark.log.level", "ERROR").getOrCreate())
    yield s
    s.stop()


def _run(tmp_path, contract=CONTRACT, run_id="t1"):
    rc = job.main(["--input", str(SAMPLE), "--snapshot-month", "2026-12", "--run-id", run_id,
                   "--contract", str(contract), "--report-dir", str(tmp_path), "--dry-run"])
    report = json.loads((tmp_path / "2026-12" / f"run_summary_{run_id}.json").read_text())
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
    assert report["written_to_postgres"] is False
