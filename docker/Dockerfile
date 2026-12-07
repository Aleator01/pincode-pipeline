# One image for every service (Airflow, Spark master, Spark worker), so the Spark
# driver (inside Airflow) and the executors always run the same Java, Python and Spark.
ARG AIRFLOW_IMAGE=apache/airflow:3.1.8-python3.12
ARG JAVA_IMAGE=eclipse-temurin:17-jre

FROM ${JAVA_IMAGE} AS java

FROM ${AIRFLOW_IMAGE}
# Java 17 for Spark, copied from the multi-arch Temurin image (works on amd64 and arm64)
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

USER airflow
COPY docker/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# pyspark from pip ships the full Spark runtime; point SPARK_HOME at it
ENV SPARK_HOME=/home/airflow/.local/lib/python3.12/site-packages/pyspark \
    PYSPARK_PYTHON=python \
    PYSPARK_DRIVER_PYTHON=python
ENV PATH="${JAVA_HOME}/bin:${SPARK_HOME}/bin:${PATH}"

# PostgreSQL JDBC driver for Spark
ARG PG_JDBC_VERSION=42.7.4
RUN test -d "${SPARK_HOME}/jars" \
 && curl -fsSL --retry 5 --retry-all-errors -o "${SPARK_HOME}/jars/postgresql-${PG_JDBC_VERSION}.jar" \
    "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"

ENV PYTHONPATH=/opt/pipeline/src
