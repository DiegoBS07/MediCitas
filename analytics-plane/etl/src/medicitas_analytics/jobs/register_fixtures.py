"""Entry point: register prepared raw batches (``mode=fixture``, step 8.3; decision D10.3).

    python -m medicitas_analytics.jobs.register_fixtures --fixture-path <dir> [--env test|perf]

Copies every ``<dir>/<batch_id>/`` into the raw zone and registers it COMPLETE; ``validate_raw``
validates it next. Refused in ``main`` (exit 2); a malformed fixture exits 3.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from pathlib import Path

from medicitas_analytics.application.register_fixture_batches import RegisterFixtureBatches
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job

logger = logging.getLogger("medicitas.jobs.register_fixtures")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.register_fixtures",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (test or perf; main is refused)")
    parser.add_argument("--fixture-path", required=True, help="directory with one sub-directory per batch")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        use_case = RegisterFixtureBatches(ControlRepository(config.control, config.control_schema), config.lake,
                                          config.space)
        guard_lease(config)
        result = use_case.run(Path(args.fixture_path))
        logger.info("fixture registration finished", extra={"fields": {
            "space": config.space.value, "registered": list(result.registered), "skipped": list(result.skipped)}})
        return EXIT_OK

    return run_job("register_fixtures", body)


if __name__ == "__main__":
    sys.exit(main())
