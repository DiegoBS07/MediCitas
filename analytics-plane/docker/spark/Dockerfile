# Spark image shared by spark-thrift-server and the warehouse-ddl one-shot (decision D07.5).
# Build context: analytics-plane/ (see analytics-plane/README.md, "Versiones fijadas").
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# Mount point of the shared lake volume (D07.3). The setgid bit keeps the group on new
# directories; Etapa 1 (step 1.5) sets the final group and g+rwX permissions on the volume.
RUN install -d -o spark -g spark -m 2775 /opt/medicitas/lake

# Spark defaults: Hive catalog through the standalone metastore, UTC sessions, low shuffle width.
COPY docker/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
WORKDIR /opt/spark/work-dir
