"""Entry point: recover an interrupted publication (step 7.8; decisions D05.2, D05.3).

    python -m medicitas_analytics.jobs.recover [--env main|test|perf]

Rolls forward a publication that reached VALIDATED, rolls back one that did not, refreshes the
catalog and opens the gate. Runs on the Spark Thrift Server; never injects faults. Idempotent: with
nothing pending it only checks that the gate is open. The first task of every DAG run.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Sequence

from medicitas_analytics.application.publication import RecoverPublications
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.config.settings import FAULT_POINT_VARIABLE
from medicitas_analytics.jobs.common import EXIT_OK, guard_recovery, run_job
from medicitas_analytics.jobs.publication_wiring import publication_services

logger = logging.getLogger("medicitas.jobs.recover")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.recover", description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        # The fault point (if any) belongs to the publish task, never to its recovery.
        environ = {key: value for key, value in os.environ.items() if key != FAULT_POINT_VARIABLE}
        config = AnalyticsConfig.from_environment(space=args.env, environ=environ)
        guard_recovery(config)
        services = publication_services(config)
        with services.runner:
            result = RecoverPublications(services.journal, services.protocol, services.gate, services.catalog).run()
        logger.info("recover finished", extra={"fields": {
            "space": config.space.value, "rolled_forward": list(result.rolled_forward),
            "rolled_back": list(result.rolled_back), "gate_reopened": result.gate_reopened}})
        return EXIT_OK

    return run_job("recover", body)


if __name__ == "__main__":
    sys.exit(main())
