"""Entry point: publish the validated publication (step 7.8; decisions D05.2, D05.3).

    python -m medicitas_analytics.jobs.publish [--env main|test|perf] [--publication-id <pub-…>]
                                               [--step lock|swap|refresh|unlock|all]
                                               [--fault-point publish.after_k_swaps[:K]|publish.before_unlock]

Lock the gate, swap every journal entry, refresh, complete the journal and the batches, unlock. Runs
on the Spark Thrift Server (no Spark application). Exit 0: published or nothing to publish (a second
run on a COMPLETED publication changes nothing); exit 1: failed, the gate stays locked until
``recover`` finishes the publication; exit 2: configuration (a fault point in ``main``).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from medicitas_analytics.application.publication import PublishPublication
from medicitas_analytics.application.publication.publish import ALL_STEPS, STEPS
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.faults import fault_injector_for
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job
from medicitas_analytics.jobs.publication_wiring import publication_services

logger = logging.getLogger("medicitas.jobs.publish")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.publish", description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--publication-id", default=None, help="publication to publish (default: the open one)")
    parser.add_argument("--step", default=ALL_STEPS, choices=STEPS, help="one phase only (default: all)")
    parser.add_argument("--fault-point", default=None, help="fault injection, e.g. publish.after_k_swaps:3 (not in main)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env, fault_point=args.fault_point)
        guard_lease(config)
        services = publication_services(config, fault_injector_for(config.fault_point, config.space))
        with services.runner:
            result = PublishPublication(services.journal, services.protocol).run(args.publication_id, args.step)
        logger.info("publish finished", extra={"fields": {
            "space": config.space.value, "step": args.step,
            "publication_id": None if result is None else result.publication_id,
            "swapped": 0 if result is None else result.swapped,
            "already_completed": result is not None and result.already_completed,
        }})
        return EXIT_OK

    return run_job("publish", body)


if __name__ == "__main__":
    sys.exit(main())
