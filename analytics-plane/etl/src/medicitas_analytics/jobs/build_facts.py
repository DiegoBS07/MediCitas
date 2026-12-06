"""Entry point: stage the affected fact partitions of a publication (step 6.5; decision D03.8).

    spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \\
        <site-packages>/medicitas_analytics/jobs/build_facts.py [options]
    python -m medicitas_analytics.jobs.build_facts [options]     # same session settings

Options: ``--env main|test|perf`` · ``--run-id`` (default ``build-<UTC time>``; pass the same as
``build_dimensions``) · ``--dag-run-id`` · ``--publication-id`` (default: the only open publication).

Without an open publication there is nothing to build: the job logs it and exits 0. On success the
publication is STAGED with one PENDING journal entry per table and affected partition (Etapa 7
validates and publishes it).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from pyspark.sql import SparkSession

from medicitas_analytics.application.facts import BuildFacts
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog
from medicitas_analytics.infrastructure.control import PublicationJournalRepository, RunMetricsRepository
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.staging import CatalogStagedTables
from medicitas_analytics.infrastructure.warehouse import (
    CatalogPublishedWarehouse,
    LakePublicationStore,
    QuarantineStaleRecords,
)
from medicitas_analytics.jobs.common import EXIT_OK, default_run_id, run_job

logger = logging.getLogger("medicitas.jobs.build_facts")

APP_NAME = "medicitas-build-facts"


def build_facts_use_case(config: AnalyticsConfig, spark: SparkSession) -> BuildFacts:
    warehouse = config.space.warehouse_database
    return BuildFacts(
        journal=PublicationJournalRepository(config.control, config.control_schema),
        staged=CatalogStagedTables(spark, config.space.staging_database),
        published=CatalogPublishedWarehouse(spark, warehouse),
        store=LakePublicationStore(spark, config.lake),
        catalog=MetastoreCatalog(spark, warehouse),
        stale_records=QuarantineStaleRecords(spark, config.lake, config.space.staging_database),
        metrics=RunMetricsRepository(config.control, config.control_schema),
    )


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.build_facts", description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--run-id", default=None, help="run_metrics key (default: build-<UTC time>)")
    parser.add_argument("--dag-run-id", default=None, help="Airflow dag_run_id, recorded in run_metrics")
    parser.add_argument("--publication-id", default=None, help="publication to build (default: the open one)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        spark = create_spark_session(APP_NAME, config.spark)
        try:
            result = build_facts_use_case(config, spark).run(
                run_id=args.run_id or default_run_id("build"), dag_run_id=args.dag_run_id,
                publication_id=args.publication_id)
        finally:
            spark.stop()
        logger.info("facts finished", extra={"fields": {
            "space": config.space.value,
            "publication_id": None if result is None else result.publication_id,
            "months": [] if result is None else list(result.months),
        }})
        return EXIT_OK

    return run_job("build_facts", body)


if __name__ == "__main__":
    sys.exit(main())
