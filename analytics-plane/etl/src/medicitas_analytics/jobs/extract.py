"""Entry point: extract one raw batch (step 4.6).

    python -m medicitas_analytics.jobs.extract --mode initial|incremental [--env main|test|perf]
                                               [--fault-point extract.after_n_rows:100]

``build_extract_batch`` is the composition root, reused by the integration tests.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from medicitas_analytics.application.extract_batch import EXTRACTION_MODES, ExtractBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.faults import FaultInjector, fault_injector_for
from medicitas_analytics.infrastructure.oltp import JsonRecordSerializer, OltpReader
from medicitas_analytics.infrastructure.raw import RawBatchWriter
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.extract")


def build_extract_batch(config: AnalyticsConfig, faults: FaultInjector | None = None) -> ExtractBatch:
    return ExtractBatch(
        control=ControlRepository(config.control, config.control_schema),
        scheduler=OltpReader(config.scheduler, config.extract_itersize),
        catalog=OltpReader(config.catalog, config.extract_itersize),
        writer=RawBatchWriter(config.lake, JsonRecordSerializer(), config.extract_rows_per_file),
        lake=config.lake,
        faults=faults if faults is not None else fault_injector_for(config.fault_point, config.space),
    )


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.extract", description=__doc__.splitlines()[0])
    parser.add_argument("--mode", required=True, choices=[mode.value for mode in EXTRACTION_MODES])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--fault-point", default=None, help="test spaces only, e.g. extract.after_n_rows:100")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env, fault_point=args.fault_point)
        guard_lease(config)
        result = build_extract_batch(config).run(ExtractionMode(args.mode))
        logger.info("extraction finished", extra={"fields": {
            "batch_id": result.batch_id, "space": config.space.value, "records": result.record_counts}})
        return EXIT_OK

    return run_job("extract", body)


if __name__ == "__main__":
    sys.exit(main())
