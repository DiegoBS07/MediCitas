"""Entry point: delete directories of old publications (step 7.8; decision D05.4).

    python -m medicitas_analytics.jobs.gc_publications [--env main|test|perf] [--keep 3] [--dry-run]

Keeps what the metastore references, what an unfinished publication may need and the last ``--keep``
completed publications of every table and fact partition; deletes the rest (see
``application/publication/gc.py``). ``--dry-run`` only lists what would be deleted.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence

from medicitas_analytics.application.publication import CollectPublications
from medicitas_analytics.application.publication.gc import DEFAULT_KEEP
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.jobs.common import EXIT_OK, guard_lease, run_job
from medicitas_analytics.jobs.publication_wiring import publication_services

logger = logging.getLogger("medicitas.jobs.gc_publications")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.gc_publications",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--keep", type=int, default=DEFAULT_KEEP, help="completed publications kept per table/partition")
    parser.add_argument("--dry-run", action="store_true", help="only list what would be deleted")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        guard_lease(config)
        services = publication_services(config)
        with services.runner:
            result = CollectPublications(config.lake, services.catalog, services.journal, args.keep).run(args.dry_run)
        logger.info("gc finished", extra={"fields": {
            "space": config.space.value, "deleted": len(result.deleted), "kept": len(result.kept),
            "dry_run": args.dry_run}})
        return EXIT_OK

    return run_job("gc_publications", body)


if __name__ == "__main__":
    sys.exit(main())
