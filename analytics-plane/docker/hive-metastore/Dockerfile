# Standalone Hive Metastore 3.1.3 with a PostgreSQL backend (decisions D07.4 and D07.5).
# Used by the hive-metastore-init one-shot (schematool) and the hive-metastore service.
# Build context: analytics-plane/ (see analytics-plane/README.md, "Versiones fijadas").
FROM apache/hive:3.1.3

USER root

# The image bundles postgresql-9.4.1208 (2016), which cannot authenticate against PostgreSQL 18
# (SCRAM-SHA-256). Replace it with the current driver, verified by checksum.
ARG POSTGRES_JDBC_VERSION=42.7.15
RUN rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar
ADD --chmod=644 \
    --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar \
    /opt/hive/lib/

# hive-site.xml is rendered at start-up from this template with secrets from the environment.
RUN rm -f /opt/hive/conf/hive-site.xml
COPY docker/conf/hive-site.xml.template /opt/hive/conf/hive-site.xml.template
COPY --chmod=755 docker/hive-metastore/render-config.sh /usr/local/bin/render-config.sh

# Mount point of the shared lake volume (D07.3); warehouse-ddl sets its common group and g+rwX.
RUN install -d -o hive -g hive -m 2775 /opt/medicitas/lake

ENV SERVICE_NAME=metastore \
    DB_DRIVER=postgres \
    IS_RESUME=true

USER hive
ENTRYPOINT ["/usr/local/bin/render-config.sh"]
CMD []
