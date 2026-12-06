"""Use case: recover after an interrupted pipeline (step 7.5; decisions D05.2, D05.3).

Run as the first task of every DAG run (and on demand). For each publication that is not finished:

- VALIDATED, LOCKED or SWAPPING → **roll forward**: its directories are complete and validated, so the
  remaining PENDING swaps are applied and it is completed;
- PLANNED or STAGED → **roll back**: whatever was swapped (normally nothing) goes back to
  ``old_location`` (new partitions are dropped) and the publication is ROLLED_BACK; its batches stay
  STAGED and are published by the next run.

Then every warehouse table of the space is refreshed and the gate is opened if it is still locked
(e.g. a crash between COMPLETED and unlock). Until that point the views keep failing with the gate's
error: no partial result is ever exposed. Running it again finds nothing to do (idempotent).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from medicitas_analytics.application.publication.gate import PublicationGate
from medicitas_analytics.application.publication.ports import CatalogWriter, PublicationJournal
from medicitas_analytics.application.publication.protocol import ROLL_FORWARD_STATUSES, PublicationProtocol
from medicitas_analytics.domain.warehouse import GATE_TABLE, META_SCHEMAS, WAREHOUSE_SCHEMAS

logger = logging.getLogger(__name__)

REFRESHED_TABLES: tuple[str, ...] = (*WAREHOUSE_SCHEMAS, *META_SCHEMAS, GATE_TABLE)


@dataclass(frozen=True)
class RecoveryResult:
    rolled_forward: tuple[str, ...] = ()
    rolled_back: tuple[str, ...] = ()
    gate_reopened: bool = False
    actions: dict[str, int] = field(default_factory=dict)

    @property
    def nothing_to_do(self) -> bool:
        return not (self.rolled_forward or self.rolled_back or self.gate_reopened)


class RecoverPublications:
    def __init__(self, journal: PublicationJournal, protocol: PublicationProtocol, gate: PublicationGate,
                 catalog: CatalogWriter) -> None:
        self._journal = journal
        self._protocol = protocol
        self._gate = gate
        self._catalog = catalog

    def run(self) -> RecoveryResult:
        forward: list[str] = []
        back: list[str] = []
        swaps: dict[str, int] = {}
        for publication in self._journal.open_publications():
            pid = publication.publication_id
            if publication.status in ROLL_FORWARD_STATUSES:
                swaps[pid] = self._protocol.roll_forward(publication)
                forward.append(pid)
            else:
                swaps[pid] = self._protocol.roll_back(publication)
                back.append(pid)
        if forward or back:
            for table in REFRESHED_TABLES:
                self._catalog.refresh(table)
        reopened = self._gate.is_locked()
        if reopened:
            self._gate.unlock()
        result = RecoveryResult(tuple(forward), tuple(back), reopened, swaps)
        logger.info("recovery finished", extra={"fields": {
            "rolled_forward": forward, "rolled_back": back, "gate_reopened": reopened, "swaps": swaps}})
        return result
