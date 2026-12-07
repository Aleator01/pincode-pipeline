"""Connection settings for the target Postgres database, read from the environment."""
from __future__ import annotations

import os
from pathlib import Path


def settings() -> dict:
    return {
        "host": os.environ.get("PINCODE_DB_HOST", "postgres"),
        "port": int(os.environ.get("PINCODE_DB_PORT", "5432")),
        "dbname": os.environ.get("PINCODE_DB_NAME", "pincode"),
        "user": os.environ.get("PINCODE_DB_USER", "pincode"),
        "password": os.environ.get("PINCODE_DB_PASSWORD", "pincode"),
    }


def connect():
    import psycopg2

    return psycopg2.connect(**settings())


def jdbc_url() -> str:
    s = settings()
    # stringtype=unspecified lets Postgres cast Spark strings into jsonb columns
    return f"jdbc:postgresql://{s['host']}:{s['port']}/{s['dbname']}?stringtype=unspecified"


def jdbc_properties() -> dict:
    s = settings()
    return {"user": s["user"], "password": s["password"], "driver": "org.postgresql.Driver"}


def apply_schema(sql_dir: str | Path) -> list[str]:
    """Run every .sql file in sql_dir in name order (they are written to be re-runnable)."""
    files = sorted(Path(sql_dir).glob("*.sql"))
    with connect() as conn, conn.cursor() as cur:
        for f in files:
            cur.execute(f.read_text(encoding="utf-8"))
    return [f.name for f in files]
