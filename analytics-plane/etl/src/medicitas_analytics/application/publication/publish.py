"""Use case: publish a validated publication (step 7.4; decisions D05.2, D05.3).

The publication is the one given or the only open one. COMPLETED → nothing to do (a repeated
``publish`` has no further effect). VALIDATED → roll forward: lock the gate, swap every entry
(dimensions, fact partitions, ``meta.load_status``, ``meta.pipeline_runs``), refresh, complete the
journal and the batches, unlock. LOCKED/SWAPPING (an interrupted publish) → the same roll forward
continues from the first PENDING entry. A publication that was never validated is refused.

``step`` runs only one phase (the DAG shows them as separate tasks: ``lock`` → ``lock_gate``,
``swap`` → ``spark_publish``, ``refresh`` → ``refresh_thrift_metadata``, ``unlock`` →
``unlock_gate``); ``all`` (the default) runs the four in order.
"""

from __future__ import annotations

from dataclasses import dataclass

from medicitas_analytics.application.publication.ports import PublicationJournal
from medicitas_analytics.application.publication.protocol import ROLL_FORWARD_STATUSES, PublicationProtocol
from medicitas_analytics.domain.publications import Publication, PublicationId, PublicationStatus
from medicitas_analytics.infrastructure.control import PublicationStateError


ALL_STEPS = "all"
STEPS: tuple[str, ...] = ("lock", "swap", "refresh", "unlock", ALL_STEPS)


@dataclass(frozen=True)
class PublishResult:
    publication_id: str
    swapped: int
    already_completed: bool


def select_publication(journal: PublicationJournal, requested: str | None) -> Publication | None:
    """The given publication, or the only open one (None when there is none)."""
    if requested is not None:
        PublicationId.parse(requested)
        publication = journal.get(requested)
        if publication is None:
            raise PublicationStateError(f"publication {requested} does not exist")
        return publication
    open_publications = journal.open_publications()
    if len(open_publications) > 1:
        raise PublicationStateError("several open publications: pass --publication-id")
    return open_publications[0] if open_publications else None


class PublishPublication:
    def __init__(self, journal: PublicationJournal, protocol: PublicationProtocol) -> None:
        self._journal = journal
        self._protocol = protocol

    def run(self, publication_id: str | None = None, step: str = ALL_STEPS) -> PublishResult | None:
        if step not in STEPS:
            raise ValueError(f"unknown publication step {step!r} (expected one of: {', '.join(STEPS)})")
        publication = select_publication(self._journal, publication_id)
        if publication is None:
            return None
        if publication.status is PublicationStatus.COMPLETED:
            return PublishResult(publication.publication_id, 0, already_completed=True)
        if publication.status not in ROLL_FORWARD_STATUSES:
            raise PublicationStateError(f"publication {publication.publication_id} is {publication.status.value}: "
                                        "only a VALIDATED publication can be published")
        swapped = 0
        if step == ALL_STEPS:
            swapped = self._protocol.roll_forward(publication)
        elif step == "lock":
            self._protocol.lock(publication)
        elif step == "swap":
            swapped = self._protocol.swap(publication)
        elif step == "refresh":
            self._protocol.refresh(publication)
        else:
            self._protocol.finish(publication)
        return PublishResult(publication.publication_id, swapped, already_completed=False)
