# Airflow 3 image: scheduler (runs the extractor and the local spark-submit jobs), api-server,
# dag-processor and the one-shot airflow-init (decisions D06.1, D03.8 and D07.5, step 2.1).
# The second target, analytics-tests, adds the test tooling for the tools-profile container
# (decision D10.2, step 2.5) without putting it in the image the pipeline runs on.
# Build context: analytics-plane/ (see analytics-plane/README.md, "Versiones fijadas").
# 3.3.2 rather than 3.4.x: the 3.4 images are Debian 13, which has no openjdk-17-jre-headless, and
# Spark 3.5 supports Java 8/11/17 only (developers' decision, Etapa 0).
FROM apache/airflow:3.3.2-python3.11 AS airflow

USER root

# Java 17 for the PySpark driver (same JDK line as the Spark Thrift Server image). The symlink
# gives an architecture-independent JAVA_HOME (amd64 / arm64).
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && ln -s "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-17 \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17

# Mount point of the shared lake volume (D07.3); warehouse-ddl sets its common group and g+rwX.
RUN install -d -o airflow -g root -m 2775 /opt/medicitas/lake

# Spark and Hive client configuration (Hive catalog through the standalone metastore, UTC
# sessions). spark-submit adds SPARK_CONF_DIR to the driver classpath, where hive-site.xml is read.
COPY docker/conf/spark-defaults.conf /opt/medicitas/spark-conf/spark-defaults.conf
COPY docker/conf/hive-site.client.xml /opt/medicitas/spark-conf/hive-site.xml
ENV SPARK_CONF_DIR=/opt/medicitas/spark-conf \
    ANALYTICS_LAKE_ROOT=/opt/medicitas/lake

# Builds the metadata database URI from the environment (AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD).
COPY --chmod=755 docker/airflow/metadata-db-uri.py /opt/medicitas/bin/airflow-metadata-db-uri

USER airflow

# The analytics package and its pinned dependencies; apache-airflow is named with its exact
# version so pip never upgrades or downgrades the Airflow of the base image. The sources are made
# writable first: setuptools builds in-tree, and folders from a Windows checkout can arrive
# read-only in the build context.
COPY --chown=airflow:root etl /tmp/medicitas-etl
RUN chmod -R u+w /tmp/medicitas-etl \
 && pip install --no-cache-dir "apache-airflow==3.3.2" /tmp/medicitas-etl \
 && rm -rf /tmp/medicitas-etl

# -----------------------------------------------------------------------------------------------
# analytics-tests: same runtime (Java, PySpark, package, Spark/Hive client configuration) plus the
# pinned test extra of the package. The analytics-plane sources are bind-mounted read-only at
# /opt/medicitas/analytics-plane by the compose service, so nothing is written next to them.
FROM airflow AS analytics-tests

COPY --chown=airflow:root etl /tmp/medicitas-etl
RUN chmod -R u+w /tmp/medicitas-etl \
 && pip install --no-cache-dir "apache-airflow==3.3.2" "/tmp/medicitas-etl[test]" \
 && rm -rf /tmp/medicitas-etl

ENV PYTHONDONTWRITEBYTECODE=1
WORKDIR /opt/medicitas/analytics-plane
ENTRYPOINT []
CMD ["pytest"]
