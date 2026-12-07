#!/bin/bash
# Runs once, the first time the Postgres volume is created: adds the database that
# backs the Hive metastore, next to Airflow's own metadata database.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$HIVE_METASTORE_DB" -v usr="$HIVE_METASTORE_DB_USER" -v pw="$HIVE_METASTORE_DB_PASSWORD" <<'EOSQL'
CREATE USER :"usr" WITH PASSWORD :'pw';
CREATE DATABASE :"db" OWNER :"usr";
EOSQL
