"""Shared plumbing of the job entry points: logging, file mode, exit codes and the pipeline lease.

Exit codes (the DAG maps them, step 8.4):

- 0 success;
- 1 the job failed for a reason a retry may fix (lost connection, killed process, injected fault):
  the DAG retries it with backoff;
- 2 invalid configuration or arguments;
- 3 a data or state error (``DataError``: a batch that fails validation, staging that does not
  reconcile, a publication that breaks a check or is in the wrong state, a lease owned by another
  run): retrying cannot help, the DAG fails the task at once.

Lease (decision D06.4): when the DAG runs a job it sets ``MEDICITAS_LEASE_OWNER`` to its run id.
Every job that writes calls ``guard_lease`` first and refuses to run unless that run holds the
pipeline lease of the execution space (renewing it). Run by hand, without the variable, no lease is
checked (developers and tests).
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from datetime import datetime, timezone

from medicitas_analytics.config import AnalyticsConfig, ConfigurationError
from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.infrastructure.control.lease import PipelineLease
from medicitas_analytics.infrastructure.structured_logging import configure_json_logging

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIGURATION = 2
EXIT_DATA = 3

LEASE_OWNER_VARIABLE = "MEDICITAS_LEASE_OWNER"

# Lake files must stay group-writable for every analytics process (common group 1500, Etapa 1).
LAKE_UMASK = 0o002

logger = logging.getLogger("medicitas.jobs")


def default_run_id(prefix: str) -> str:
    """``<prefix>-<UTC time>``: the run_metrics key of a job run outside the DAG."""
    return f"{prefix}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"


def guard_lease(config: AnalyticsConfig) -> None:
    """Raises ``LeaseError`` (a ``DataError``) unless the DAG run in ``MEDICITAS_LEASE_OWNER`` holds
    the lease of ``config``'s space; does nothing outside the DAG."""
    owner = os.environ.get(LEASE_OWNER_VARIABLE)
    if owner:
        PipelineLease(config.control, config.control_schema).verify(owner)


def guard_recovery(config: AnalyticsConfig) -> None:
    """The recovery runs first in a DAG run, before its lease: it only requires that no OTHER run
    holds the lease of the space."""
    owner = os.environ.get(LEASE_OWNER_VARIABLE)
    if owner:
        PipelineLease(config.control, config.control_schema).verify_free_or_owned(owner)


def run_job(name: str, body: Callable[[], int]) -> int:
    configure_json_logging()
    os.umask(LAKE_UMASK)
    try:
        return body()
    except ConfigurationError as error:
        logger.error("invalid configuration", extra={"fields": {"job": name, "reason": str(error)}})
        return EXIT_CONFIGURATION
    except DataError:
        logger.exception("job failed: data or state error (not retryable)", extra={"fields": {"job": name}})
        return EXIT_DATA
    except Exception:  # noqa: BLE001 - the entry point must report every failure as an exit code
        logger.exception("job failed", extra={"fields": {"job": name}})
        return EXIT_FAILED
