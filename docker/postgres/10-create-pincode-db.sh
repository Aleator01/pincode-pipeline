#!/bin/bash
# Runs once, the first time the Postgres volume is created: adds the target database
# for the pipeline next to Airflow's own metadata database.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v db="$PINCODE_DB_NAME" -v usr="$PINCODE_DB_USER" -v pw="$PINCODE_DB_PASSWORD" <<'EOSQL'
CREATE USER :"usr" WITH PASSWORD :'pw';
CREATE DATABASE :"db" OWNER :"usr";
EOSQL
