"""Entry point: invalidate Superset's cache of the exposed datasets (step 8.5; decision D08.4).

    python -m medicitas_analytics.jobs.invalidate_superset_cache [--env main|test|perf] [--publication-id <pub-…>]

Only ``main`` feeds Superset (C1): in ``test``/``perf`` it does nothing. Without ``--publication-id``
the latest COMPLETED publication is named in the datasets' description. Succeeds with nothing to do
before Etapa 9 (no pipeline account or no datasets yet).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections.abc import Sequence

from medicitas_analytics.config import AnalyticsConfig, ConfigurationError, ExecutionSpace
from medicitas_analytics.domain.publications import PublicationStatus
from medicitas_analytics.infrastructure.control import PublicationJournalRepository
from medicitas_analytics.infrastructure.superset import (
    SUPERSET_CONNECTION_VARIABLE,
    SupersetCacheInvalidator,
    SupersetEndpoint,
)
from medicitas_analytics.jobs.common import EXIT_OK, run_job

logger = logging.getLogger("medicitas.jobs.invalidate_superset_cache")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.invalidate_superset_cache",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--publication-id", default=None, help="publication named in the datasets")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        if config.space is not ExecutionSpace.MAIN:
            logger.info("Superset only reads the main space: nothing to invalidate",
                        extra={"fields": {"space": config.space.value}})
            return EXIT_OK
        raw = os.environ.get(SUPERSET_CONNECTION_VARIABLE)
        if not raw:
            raise ConfigurationError(f"environment variable {SUPERSET_CONNECTION_VARIABLE} must be set")
        publication_id = args.publication_id or latest_completed(config)
        result = SupersetCacheInvalidator(SupersetEndpoint.from_airflow_json(raw), config.space.warehouse_database) \
            .invalidate(publication_id or "sin publicación")
        logger.info("cache invalidation finished", extra={"fields": {
            "status": result.status.value, "datasets": list(result.datasets), "publication_id": publication_id}})
        return EXIT_OK

    return run_job("invalidate_superset_cache", body)


def latest_completed(config: AnalyticsConfig) -> str | None:
    statuses = PublicationJournalRepository(config.control, config.control_schema).statuses()
    completed = sorted(pid for pid, status in statuses.items() if status is PublicationStatus.COMPLETED)
    return completed[-1] if completed else None


if __name__ == "__main__":
    sys.exit(main())
