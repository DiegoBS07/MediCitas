"""Entry point: stage the VALIDATED, not yet published batches (step 5.7; decision D03.8).

    spark-submit --master "local[${SPARK_LOCAL_CORES}]" --driver-memory "${SPARK_DRIVER_MEMORY}" \\
        <site-packages>/medicitas_analytics/jobs/stage_batch.py [options]
    python -m medicitas_analytics.jobs.stage_batch [options]     # same session settings

Options: ``--env main|test|perf`` · ``--run-id`` (default ``stage-<UTC time>``) · ``--dag-run-id`` ·
``--batch-id`` (only that batch) · ``--mode`` (recorded in run_metrics; default: the batches' mode) ·
``--fault-point`` (``stage.after_write[:N]``, refused in ``main``).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from medicitas_analytics.application.stage_batch import StageBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.control import ControlRepository, RunMetricsRepository
from medicitas_analytics.infrastructure.faults import FaultInjector, fault_injector_for
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.staging import PublishedClinicDirectory, RawBatchReader, StagingStore
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.stage_batch")

APP_NAME = "medicitas-stage-batch"


def build_stage_batch(config: AnalyticsConfig, spark: SparkSession, faults: FaultInjector | None = None) -> StageBatch:
    return StageBatch(
        control=ControlRepository(config.control, config.control_schema),
        metrics=RunMetricsRepository(config.control, config.control_schema),
        raw_records=RawBatchReader(spark, config.lake),
        store=StagingStore(spark, config.lake, config.space.staging_database),
        clinics=PublishedClinicDirectory(spark, config.space.warehouse_database),
        faults=faults if faults is not None else fault_injector_for(config.fault_point, config.space),
    )


def default_run_id() -> str:
    return f"stage-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.stage_batch", description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--run-id", default=None, help="run_metrics key (default: stage-<UTC time>)")
    parser.add_argument("--dag-run-id", default=None, help="Airflow dag_run_id, recorded in run_metrics")
    parser.add_argument("--batch-id", default=None, help="stage only this batch")
    parser.add_argument("--mode", default=None, help="run mode recorded in run_metrics")
    parser.add_argument("--fault-point", default=None, help="fault injection, e.g. stage.after_write (not in main)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env, fault_point=args.fault_point)
        guard_lease(config)
        faults = fault_injector_for(config.fault_point, config.space)  # configuration errors before Spark starts
        spark = create_spark_session(APP_NAME, config.spark)
        try:
            result = build_stage_batch(config, spark, faults).run(
                run_id=args.run_id or default_run_id(), dag_run_id=args.dag_run_id, batch_id=args.batch_id,
                mode=args.mode)
        finally:
            spark.stop()
        logger.info("staging finished", extra={"fields": {
            "space": config.space.value, "run_id": result.run_id,
            "batches": [batch.batch_id for batch in result.batches],
            "read": result.counts.read, "valid": result.counts.valid, "rejected": result.counts.rejected,
        }})
        return EXIT_OK

    return run_job("stage_batch", body)


if __name__ == "__main__":
    sys.exit(main())
