"""Entry point: record the final status of a pipeline run (step 8.2; decision D06.6).

    python -m medicitas_analytics.jobs.record_run_metrics --run-id <id> [--env …] [--dag-run-id <id>]
        [--mode <mode>] [--failed-tasks t1,t2]

Status ``FAILED`` when any task failed (they are logged), ``SUCCESS`` otherwise. Runs at the end of
every DAG run, also after a failure, so ``run_metrics`` always has the run's final state.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.control import RunMetricsRepository
from medicitas_analytics.jobs.common import EXIT_OK, run_job

logger = logging.getLogger("medicitas.jobs.record_run_metrics")

SUCCESS, FAILED = "SUCCESS", "FAILED"


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.record_run_metrics",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--run-id", required=True, help="run_metrics key (the DAG run id)")
    parser.add_argument("--dag-run-id", default=None, help="Airflow dag_run_id")
    parser.add_argument("--mode", default="incremental", help="run mode")
    parser.add_argument("--failed-tasks", default="", help="comma-separated failed task ids")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        failed = [task for task in args.failed_tasks.split(",") if task]
        status = FAILED if failed else SUCCESS
        RunMetricsRepository(config.control, config.control_schema).finish(args.run_id, args.dag_run_id, args.mode,
                                                                           status)
        logger.info("run finished", extra={"fields": {
            "space": config.space.value, "run_id": args.run_id, "status": status, "failed_tasks": failed}})
        return EXIT_OK

    return run_job("record_run_metrics", body)


if __name__ == "__main__":
    sys.exit(main())
