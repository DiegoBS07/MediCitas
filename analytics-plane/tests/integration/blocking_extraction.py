"""Helper process of the SIGKILL recovery test (not a test module).

Runs an initial extraction in the ``test`` space with a fault injector that, after ``rows`` rows,
writes ``marker`` and blocks: the parent test then kills this process with SIGKILL while the batch
is half written (decision D10.5, "interrupción real del proceso").

    python tests/integration/blocking_extraction.py <marker> <rows>
"""

from __future__ import annotations

import os
import sys
import time
from dataclasses import replace
from pathlib import Path

from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.infrastructure.faults import FaultPoint
from medicitas_analytics.jobs.common import LAKE_UMASK
from medicitas_analytics.jobs.extract import build_extract_batch


class BlockingFaultInjector:
    """Test double of FaultInjector: signals and waits to be killed instead of raising."""

    def __init__(self, marker: Path, rows: int) -> None:
        self._marker = marker
        self._rows = rows

    def reached(self, point: FaultPoint, count: int = 1) -> None:
        if point is FaultPoint.EXTRACT_AFTER_N_ROWS and count >= self._rows:
            self._marker.write_text(str(os.getpid()))
            while True:
                time.sleep(60)


def main(marker: str, rows: str) -> None:
    os.umask(LAKE_UMASK)
    config = AnalyticsConfig.from_environment(space="test")
    config = replace(config, extract_itersize=100, extract_rows_per_file=1_000)
    build_extract_batch(config, BlockingFaultInjector(Path(marker), int(rows))).run(ExtractionMode.INITIAL)


if __name__ == "__main__":
    main(*sys.argv[1:3])
