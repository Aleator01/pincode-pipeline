"""Create the Hive tables and overwrite one month's partition of them."""
from __future__ import annotations

import re
from pathlib import Path

PARTITION_COLUMN = "snapshot_month"


def statements(sql_text: str, warehouse: str) -> list[str]:
    """Split the schema file into statements, drop comments, fill in ${WAREHOUSE}."""
    text = "\n".join(re.sub(r"--.*$", "", line) for line in sql_text.splitlines())
    text = text.replace("${WAREHOUSE}", warehouse.rstrip("/"))
    return [s.strip() for s in text.split(";") if s.strip()]


def warehouse_dir(spark) -> str:
    return spark.conf.get("spark.sql.warehouse.dir")


def _mkdirs(spark, location: str) -> None:
    """Create a table directory up front, so it belongs to the user that writes the data."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(location)
    path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).mkdirs(path)


def ensure_schema(spark, sql_path: str | Path) -> list[str]:
    stmts = statements(Path(sql_path).read_text(encoding="utf-8"), warehouse_dir(spark))
    for stmt in stmts:
        m = re.search(r"LOCATION\s+'([^']+)'", stmt)
        if m:
            _mkdirs(spark, m.group(1))
        spark.sql(stmt)
    return stmts


def overwrite_month(df, table: str, month: str) -> None:
    """Replace partition snapshot_month=<month> of `table` with df (columns matched by name)."""
    spark = df.sparkSession
    columns = [c for c in spark.table(table).columns if c != PARTITION_COLUMN]
    view = "_load_" + re.sub(r"\W", "_", table)
    df.select(*columns).createOrReplaceTempView(view)
    spark.sql(
        f"INSERT OVERWRITE TABLE {table} PARTITION ({PARTITION_COLUMN} = '{month}') "
        f"SELECT {', '.join(f'`{c}`' for c in columns)} FROM {view}"
    )
    spark.catalog.dropTempView(view)
