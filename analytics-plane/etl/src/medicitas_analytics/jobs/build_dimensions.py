"""Entry point: build the dimensions of the next publication (step 6.5; decision D03.8).

    spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \\
        <site-packages>/medicitas_analytics/jobs/build_dimensions.py [options]
    python -m medicitas_analytics.jobs.build_dimensions [options]     # same session settings

Options: ``--env main|test|perf`` · ``--run-id`` (default ``build-<UTC time>``) · ``--dag-run-id`` ·
``--publication-id`` (reuse or create this id; default: the open buildable publication or a new
one) · ``--mode`` (recorded in the journal and run_metrics; default: the batches' mode) ·
``--batch-ids b1,b2|all`` (reprocess: apply those staged/published batches instead of the STAGED ones).

Without STAGED batches there is nothing to publish: the job logs it and exits 0. The final log line
carries the ``publication_id`` that ``build_facts`` continues.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from pyspark.sql import SparkSession

from medicitas_analytics.application.dimensions import BuildDimensions
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog, SparkSqlRunner
from medicitas_analytics.infrastructure.control import (
    ControlRepository,
    PublicationJournalRepository,
    RunMetricsRepository,
)
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.staging import CatalogStagedTables
from medicitas_analytics.infrastructure.warehouse import CatalogPublishedWarehouse, LakePublicationStore
from medicitas_analytics.jobs.common import EXIT_OK, default_run_id, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.build_dimensions")

APP_NAME = "medicitas-build-dimensions"


def build_dimensions_use_case(config: AnalyticsConfig, spark: SparkSession) -> BuildDimensions:
    return BuildDimensions(
        spark=spark,
        batches=ControlRepository(config.control, config.control_schema),
        journal=PublicationJournalRepository(config.control, config.control_schema),
        staged=CatalogStagedTables(spark, config.space.staging_database),
        published=CatalogPublishedWarehouse(spark, config.space),
        store=LakePublicationStore(spark, config.lake),
        catalog=MetastoreCatalog(SparkSqlRunner(spark), config.space),
        metrics=RunMetricsRepository(config.control, config.control_schema),
    )


def parse_batch_ids(value: str | None) -> tuple[str, ...] | None:
    """None → the STAGED batches; ``all`` → every applied batch (empty tuple); else the listed ones."""
    if value is None:
        return None
    if value.strip() == "all":
        return ()
    return tuple(item.strip() for item in value.split(",") if item.strip())


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.build_dimensions",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--run-id", default=None, help="run_metrics key (default: build-<UTC time>)")
    parser.add_argument("--dag-run-id", default=None, help="Airflow dag_run_id, recorded in the journal")
    parser.add_argument("--publication-id", default=None, help="publication to (re)build")
    parser.add_argument("--mode", default=None, help="run mode recorded in the journal and run_metrics")
    parser.add_argument("--batch-ids", default=None,
                        help="reprocess: comma-separated staged/published batches, or 'all' (default: the STAGED ones)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        guard_lease(config)
        spark = create_spark_session(APP_NAME, config.spark)
        try:
            result = build_dimensions_use_case(config, spark).run(
                run_id=args.run_id or default_run_id("build"), dag_run_id=args.dag_run_id,
                publication_id=args.publication_id, mode=args.mode, batch_ids=parse_batch_ids(args.batch_ids))
        finally:
            spark.stop()
        logger.info("dimensions finished", extra={"fields": {
            "space": config.space.value,
            "publication_id": None if result is None else result.publication_id,
            "tables": [] if result is None else list(result.tables),
        }})
        return EXIT_OK

    return run_job("build_dimensions", body)


if __name__ == "__main__":
    sys.exit(main())
