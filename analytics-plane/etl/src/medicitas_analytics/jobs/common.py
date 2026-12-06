"""Shared plumbing of the job entry points: logging, file mode and exit codes.

Exit codes: 0 success, 1 the job ran and failed (data or state error, e.g. a batch that fails
validation or an injected fault), 2 invalid configuration or arguments.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from datetime import datetime, timezone

from medicitas_analytics.config import ConfigurationError
from medicitas_analytics.infrastructure.structured_logging import configure_json_logging

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIGURATION = 2

# Lake files must stay group-writable for every analytics process (common group 1500, Etapa 1).
LAKE_UMASK = 0o002

logger = logging.getLogger("medicitas.jobs")


def default_run_id(prefix: str) -> str:
    """``<prefix>-<UTC time>``: the run_metrics key of a job run outside the DAG."""
    return f"{prefix}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"


def run_job(name: str, body: Callable[[], int]) -> int:
    configure_json_logging()
    os.umask(LAKE_UMASK)
    try:
        return body()
    except ConfigurationError as error:
        logger.error("invalid configuration", extra={"fields": {"job": name, "reason": str(error)}})
        return EXIT_CONFIGURATION
    except Exception:  # noqa: BLE001 - the entry point must report every failure as an exit code
        logger.exception("job failed", extra={"fields": {"job": name}})
        return EXIT_FAILED
