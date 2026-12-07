import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for p in (ROOT / "src", ROOT / "jobs"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark with Hive support and a throwaway embedded (Derby) metastore."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    base = tmp_path_factory.mktemp("spark")
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.ui.enabled", "false")
         .config("spark.log.level", "ERROR")
         .config("spark.sql.warehouse.dir", f"file:{base / 'warehouse'}")
         .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                 f"jdbc:derby:;databaseName={base / 'metastore_db'};create=true")
         .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={base}")
         .enableHiveSupport()
         .getOrCreate())
    yield s
    s.stop()
