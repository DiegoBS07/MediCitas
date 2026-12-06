"""SparkSession factory of the PySpark jobs (decisions D03.5 and D03.8, step 5.7).

Spark runs in local mode inside the Airflow container (``local[SPARK_LOCAL_CORES]``). The Hive
catalog, the metastore URI, the lake umask and the shuffle width come from ``spark-defaults.conf``
and ``hive-site.xml`` in ``SPARK_CONF_DIR`` (image configuration, Etapa 2); this factory adds what
the jobs must never run without, whatever that file says:

- ``spark.sql.session.timeZone=UTC``: timestamps are UTC instants (D03.5);
- ``spark.sql.legacy.timeParserPolicy=CORRECTED``: an impossible date (``2026-02-30``) is NULL,
  which rule R04 rejects, instead of an upgrade exception that would abort the job;
- ``spark.ui.enabled=false``: no port is published for a web UI (D09.4), so none is started;
- Parquet rebase modes ``CORRECTED``: ``dim_professional`` stores ``valid_from_utc = 0001-01-01``
  (D04.6), which Spark 3 refuses to write by default (dates before 1582 in the hybrid calendar).
  The files are written and read in the proleptic Gregorian calendar, as Spark 3 does natively.

The unit tests build the same session with ``hive=False`` (in-memory catalog, no metastore).
"""

from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import SparkSession

from medicitas_analytics.config.settings import SparkSettings

_REQUIRED_CONF = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    "spark.ui.enabled": "false",
    "spark.sql.parquet.datetimeRebaseModeInWrite": "CORRECTED",
    "spark.sql.parquet.int96RebaseModeInWrite": "CORRECTED",
    "spark.sql.parquet.datetimeRebaseModeInRead": "CORRECTED",
    "spark.sql.parquet.int96RebaseModeInRead": "CORRECTED",
}


def create_spark_session(
    app_name: str,
    settings: SparkSettings,
    *,
    hive: bool = True,
    extra_conf: Mapping[str, str] | None = None,
) -> SparkSession:
    builder = (SparkSession.builder
               .appName(app_name)
               .master(f"local[{settings.local_cores}]")
               .config("spark.driver.memory", settings.driver_memory))
    for key, value in {**_REQUIRED_CONF, **(extra_conf or {})}.items():
        builder = builder.config(key, value)
    builder = builder.enableHiveSupport() if hive else builder.config("spark.sql.catalogImplementation", "in-memory")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
