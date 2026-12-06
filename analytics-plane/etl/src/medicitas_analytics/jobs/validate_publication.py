"""Entry point: validate the staged publication (step 7.8; decisions D03.8, D05.2).

    spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \\
        <site-packages>/medicitas_analytics/jobs/validate_publication.py [--env …] [--publication-id <pub-…>]

Builds ``meta.load_status``/``meta.pipeline_runs`` of the publication and checks it as it will be
exposed. Exit 0: VALIDATED (or nothing to validate); exit 1: FAILED (the violations are logged and
stored in the journal) or the publication is not STAGED.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from pyspark.sql import SparkSession

from medicitas_analytics.application.publication import ValidatePublication
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog, SparkSqlRunner
from medicitas_analytics.infrastructure.control import PublicationJournalRepository, RunMetricsRepository
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.staging import CatalogStagedTables
from medicitas_analytics.infrastructure.warehouse import CatalogPublishedWarehouse, LakePublicationStore
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.validate_publication")

APP_NAME = "medicitas-validate-publication"


def validate_publication_use_case(config: AnalyticsConfig, spark: SparkSession) -> ValidatePublication:
    return ValidatePublication(
        spark=spark,
        journal=PublicationJournalRepository(config.control, config.control_schema),
        published=CatalogPublishedWarehouse(spark, config.space),
        store=LakePublicationStore(spark, config.lake),
        staged=CatalogStagedTables(spark, config.space.staging_database),
        catalog=MetastoreCatalog(SparkSqlRunner(spark), config.space),
        runs=RunMetricsRepository(config.control, config.control_schema),
    )


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.validate_publication",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--publication-id", default=None, help="publication to validate (default: the open one)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        guard_lease(config)
        spark = create_spark_session(APP_NAME, config.spark)
        try:
            result = validate_publication_use_case(config, spark).run(args.publication_id)
        finally:
            spark.stop()
        logger.info("validation finished", extra={"fields": {
            "space": config.space.value, "publication_id": None if result is None else result.publication_id}})
        return EXIT_OK

    return run_job("validate_publication", body)


if __name__ == "__main__":
    sys.exit(main())
