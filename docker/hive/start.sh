#!/bin/bash
# The stock entrypoint runs "schematool -initSchema" on every start, which fails once the
# metastore schema exists (for example after "docker compose restart"). Skip it then.
set -e
if [ "${SERVICE_NAME}" = "metastore" ] && [ "${IS_RESUME:-false}" != "true" ]; then
  if HADOOP_CLIENT_OPTS="${SERVICE_OPTS:-}" "$HIVE_HOME/bin/schematool" -dbType "${DB_DRIVER}" -info >/dev/null 2>&1; then
    echo "metastore schema already present, skipping init"
    export IS_RESUME=true
  fi
fi
exec /entrypoint.sh "$@"
