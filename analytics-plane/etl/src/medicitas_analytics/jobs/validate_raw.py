"""Entry point: validate COMPLETE raw batches and advance the checkpoint (step 4.6).

    python -m medicitas_analytics.jobs.validate_raw [--mode initial|incremental|fixture|perf ...]
                                                    [--env main|test|perf] [--batch-id <id>]

Without ``--batch-id`` every COMPLETE batch (of the ``--mode`` values, if given; the option can be
repeated) is validated in extraction order. The DAG validates prepared batches with
``--mode fixture --mode perf`` (step 8.3; ``perf`` since the generator of step 10.3). Exits 3 if any
batch fails validation.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.raw import RawBatchInspector
from medicitas_analytics.jobs.common import EXIT_DATA, EXIT_OK, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.validate_raw")


def build_validate_raw_batch(config: AnalyticsConfig) -> ValidateRawBatch:
    return ValidateRawBatch(
        control=ControlRepository(config.control, config.control_schema),
        inspector=RawBatchInspector(config.lake),
    )


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.validate_raw",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--mode", action="append", default=None, choices=[mode.value for mode in ExtractionMode],
                        help="validate only batches of this mode (repeatable)")
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--batch-id", default=None, help="validate only this batch")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        guard_lease(config)
        modes = frozenset(ExtractionMode(mode) for mode in args.mode) if args.mode else None
        outcomes = build_validate_raw_batch(config).run(batch_id=args.batch_id, modes=modes)
        if not outcomes:
            logger.info("no COMPLETE batch to validate", extra={"fields": {"space": config.space.value}})
        failed = [outcome.batch_id for outcome in outcomes if not outcome.valid]
        logger.info("validation finished", extra={"fields": {
            "space": config.space.value,
            "validated": [outcome.batch_id for outcome in outcomes if outcome.valid],
            "failed": failed,
        }})
        return EXIT_DATA if failed else EXIT_OK

    return run_job("validate_raw", body)


if __name__ == "__main__":
    sys.exit(main())
