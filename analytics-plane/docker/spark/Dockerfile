# Spark image shared by spark-thrift-server and the warehouse-ddl one-shot (decision D07.5).
# Build context: analytics-plane/ (see analytics-plane/README.md, "Versiones fijadas").
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root

# Mount point of the shared lake volume (D07.3). The setgid bit keeps the group on new
# directories; warehouse-ddl (bootstrap/warehouse/warehouse-ddl.sh) sets the common lake group
# and g+rwX permissions on the volume.
RUN install -d -o spark -g spark -m 2775 /opt/medicitas/lake

# The base image leaves the spark user without a home (/nonexistent); beeline, the evaluator's
# access path to the Thrift Server (D09.4), keeps its history under the Java user.home.
RUN install -d -o spark -g spark -m 0750 /home/spark \
 && usermod --home /home/spark spark

# Spark defaults: Hive catalog through the standalone metastore, UTC sessions, low shuffle width.
COPY docker/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
WORKDIR /opt/spark/work-dir
