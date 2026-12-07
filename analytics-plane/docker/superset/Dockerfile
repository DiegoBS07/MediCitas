# Apache Superset 5 with the HiveServer2 client for the Spark Thrift Server (decision D07.5).
# Used by the superset-init one-shot and the superset service.
# Build context: analytics-plane/ (see analytics-plane/README.md, "Versiones fijadas").
FROM apache/superset:5.0.0

USER root

# The 5.0 image ships no database drivers and its virtualenv (/app/.venv) has no pip: install
# with uv. PyHive + pure SASL for hive:// (Spark Thrift Server), psycopg2 for the metadata DB.
RUN uv pip install --python /app/.venv/bin/python --no-cache \
      PyHive==0.7.0 \
      thrift==0.25.0 \
      thrift-sasl==0.4.3 \
      pure-sasl==0.6.2 \
      psycopg2-binary==2.9.13

COPY docker/conf/superset_config.py /app/pythonpath/superset_config.py

USER superset
