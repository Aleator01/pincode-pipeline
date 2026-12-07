# Hive 3.1 (metastore + HiveServer2) with the PostgreSQL JDBC driver, so the metastore
# keeps its catalog in the Postgres service.
# Hive 3.1 because Spark's built-in Hive client (2.3) speaks the metastore API that
# Hive 3.1 serves; Hive 4 metastores drop calls that client still uses.
ARG HIVE_IMAGE=apache/hive:3.1.3
FROM ${HIVE_IMAGE}
ARG PG_JDBC_VERSION=42.7.4
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar /opt/hive/lib/
COPY --chmod=755 docker/hive/start.sh /start.sh
ENTRYPOINT ["/start.sh"]
