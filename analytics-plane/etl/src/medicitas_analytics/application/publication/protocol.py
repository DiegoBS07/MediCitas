"""The swap protocol of a publication: roll forward and roll back (steps 7.4 and 7.5; decision D05.2).

Every journal entry says what to swap: a non-partitioned table (``SET LOCATION``), an existing
partition (``PARTITION … SET LOCATION``) or a new one (``ADD PARTITION``; its rollback is
``DROP PARTITION``). Each swap is one atomic metastore operation and is recorded right after it
happens (``PENDING`` → ``SWAPPED``); consistency **between** entries comes from the gate, which is
locked before the first swap and only opened once the journal says ``COMPLETED``.

- **Roll forward** (a validated publication, or one interrupted while swapping): lock the gate, swap
  every entry still ``PENDING``, ``REFRESH`` every touched table, complete the journal and the
  batches (``warehouse_apply = PUBLISHED``) in one transaction, unlock. The new directories were
  complete and validated before the first swap, so finishing them is always correct.
- **Roll back** (a publication that never reached ``VALIDATED``): put every ``SWAPPED`` entry back
  to its ``old_location`` (or drop the partition it added), mark the rest ``ROLLED_BACK`` and the
  publication ``ROLLED_BACK``. The gate stays as it is; the caller opens it.

Both are idempotent: swapping to the location a table already has, or redoing a recorded step,
changes nothing. Fault points ``publish.after_k_swaps`` and ``publish.before_unlock`` (C12).
"""

from __future__ import annotations

import logging

from medicitas_analytics.application.publication.gate import PublicationGate
from medicitas_analytics.application.publication.ports import CatalogWriter, PublicationJournal
from medicitas_analytics.domain.publications import Publication, PublicationStatus, SwapEntry, SwapStatus
from medicitas_analytics.infrastructure.control.publications import PublicationStateError
from medicitas_analytics.infrastructure.faults import FaultInjector, FaultPoint, NoOpFaultInjector

logger = logging.getLogger(__name__)

ROLL_FORWARD_STATUSES = (PublicationStatus.VALIDATED, PublicationStatus.LOCKED, PublicationStatus.SWAPPING)
_OPEN_STATUSES = tuple(status for status in PublicationStatus if not status.is_terminal)


class PublicationProtocol:
    def __init__(self, journal: PublicationJournal, catalog: CatalogWriter, gate: PublicationGate,
                 faults: FaultInjector | None = None) -> None:
        self._journal = journal
        self._catalog = catalog
        self._gate = gate
        self._faults = faults or NoOpFaultInjector()

    # -- single swaps ---------------------------------------------------------------------------------
    def _forward(self, entry: SwapEntry) -> None:
        if not entry.partition_spec:
            self._catalog.set_table_location(entry.table_name, entry.new_location)
        elif entry.old_location is None:
            self._catalog.add_partition(entry.table_name, entry.partition_spec, entry.new_location)
        else:
            self._catalog.set_partition_location(entry.table_name, entry.partition_spec, entry.new_location)

    def _backward(self, entry: SwapEntry) -> None:
        if not entry.partition_spec:
            self._catalog.set_table_location(entry.table_name, entry.old_location)
        elif entry.old_location is None:
            self._catalog.drop_partition(entry.table_name, entry.partition_spec)
        else:
            self._catalog.set_partition_location(entry.table_name, entry.partition_spec, entry.old_location)

    def _refresh(self, entries: list[SwapEntry]) -> None:
        for table in sorted({entry.table_name for entry in entries}):
            self._catalog.refresh(table)

    # -- whole publication ----------------------------------------------------------------------------
    def roll_forward(self, publication: Publication) -> int:
        """Finishes the publication (the four steps below in order); returns the swaps done now."""
        self.lock(publication)
        swapped = self.swap(publication)
        self.refresh(publication)
        self.finish(publication)
        return swapped

    # -- steps of the roll forward (DAG tasks lock_gate, spark_publish, refresh_thrift_metadata,
    #    unlock_gate; each one idempotent and valid from the state the previous one leaves) ---------
    def _current(self, publication: Publication) -> PublicationStatus:
        pid = publication.publication_id
        current = self._journal.get(pid)
        status = publication.status if current is None else current.status
        if status not in ROLL_FORWARD_STATUSES:
            raise PublicationStateError(f"publication {pid} is {status.value}: only a validated one rolls forward")
        return status

    def lock(self, publication: Publication) -> None:
        """Closes the gate; VALIDATED → LOCKED."""
        status = self._current(publication)
        self._gate.lock()
        if status is PublicationStatus.VALIDATED:
            self._journal.advance(publication.publication_id, [PublicationStatus.VALIDATED], PublicationStatus.LOCKED)

    def swap(self, publication: Publication) -> int:
        """LOCKED → SWAPPING; swaps every PENDING entry (gate must be closed). Returns swaps done."""
        pid = publication.publication_id
        status = self._current(publication)
        if status is PublicationStatus.VALIDATED or not self._gate.is_locked():
            raise PublicationStateError(f"publication {pid}: the gate must be locked before swapping")
        if status is PublicationStatus.LOCKED:
            self._journal.advance(pid, [PublicationStatus.LOCKED], PublicationStatus.SWAPPING)
        swapped = 0
        for entry in self._journal.entries(pid):
            if entry.status is not SwapStatus.PENDING:
                continue
            self._forward(entry)
            self._journal.mark_entry(pid, entry, SwapStatus.SWAPPED)
            swapped += 1
            self._faults.reached(FaultPoint.PUBLISH_AFTER_K_SWAPS, swapped)
        return swapped

    def refresh(self, publication: Publication) -> None:
        """``REFRESH TABLE`` of every table the publication touches (Thrift Server caches)."""
        self._refresh(self._journal.entries(publication.publication_id))

    def finish(self, publication: Publication) -> None:
        """Every entry swapped → journal and batches COMPLETED/PUBLISHED, then the gate opens."""
        pid = publication.publication_id
        self._current(publication)
        entries = self._journal.entries(pid)
        pending = [entry for entry in entries if entry.status is not SwapStatus.SWAPPED]
        if pending:
            raise PublicationStateError(f"publication {pid}: {len(pending)} entries are not swapped yet")
        self._faults.reached(FaultPoint.PUBLISH_BEFORE_UNLOCK)
        self._journal.complete(pid)
        self._gate.unlock()
        logger.info("publication completed", extra={"fields": {"publication_id": pid, "entries": len(entries)}})

    def roll_back(self, publication: Publication) -> int:
        """Undoes the publication; returns how many swaps were reverted. Leaves the gate locked if
        anything had been swapped (the caller opens it after its own checks)."""
        pid = publication.publication_id
        entries = self._journal.entries(pid)
        swapped = [entry for entry in entries if entry.status is SwapStatus.SWAPPED]
        if swapped:
            self._gate.lock()
        for entry in reversed(swapped):
            self._backward(entry)
            self._journal.mark_entry(pid, entry, SwapStatus.ROLLED_BACK)
        for entry in entries:
            if entry.status is SwapStatus.PENDING:
                self._journal.mark_entry(pid, entry, SwapStatus.ROLLED_BACK)
        self._refresh(swapped)
        self._journal.advance(pid, _OPEN_STATUSES, PublicationStatus.ROLLED_BACK)
        logger.info("publication rolled back", extra={"fields": {
            "publication_id": pid, "status_before": publication.status.value, "reverted": len(swapped)}})
        return len(swapped)
