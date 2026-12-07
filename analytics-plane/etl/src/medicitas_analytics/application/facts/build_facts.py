"""Use case: stage the affected fact partitions of a publication (step 6.4; decisions D03.3, D05.1, D05.2).

1. The publication is the one given, or the only open one. It must be PLANNED or STAGED (a retry
   builds it again) and have its dimensions built (``BuildDimensions`` runs first).
2. ``FactPlanner`` decides, per staged appointment of the publication's batches, whether it is
   inserted, updated, already applied, stale or superseded, and the full new content of every
   affected partition. The plan must reconcile: ``staged = inserted + updated + already_applied +
   stale + superseded``.
3. The partitions are written to ``…/scheduled_month=M/pub=<publication_id>/`` (one file each) and
   checked as written: required columns, unique ``(tenant_id, appointment_id)`` and foreign keys
   against the dimensions this publication will expose. A failure here leaves only unreferenced
   ``pub=<id>`` directories (harmless; collected by ``gc``, Etapa 7).
4. R11 ``STALE_VERSION`` rows replace the batch's R11 file in quarantine (idempotent).
5. One PENDING journal entry per affected partition (``old_location`` NULL for a new partition), the
   publication → STAGED, and the run's counters to ``run_metrics``.

Running it again for the same publication from the same published state writes the same rows (the
plan is deterministic and ``published_at_utc`` is the publication's own instant).

With a ``RebuildScope`` (``mode=reprocess``, precision P1) the plan is ``FactPlanner.rebuild``: the
partitions of the scope are rebuilt from every staged batch of the publication, with the same
journal, validation and publication protocol.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.application.facts.planner import FactPlan, FactPlanner
from medicitas_analytics.application.facts.validation import FOREIGN_KEYS, validate_facts
from medicitas_analytics.application.warehouse_ports import (
    BuildMetrics,
    PublicationJournal,
    PublicationStore,
    PublishedWarehouse,
    StagedTables,
    StaleRecordStore,
    WarehouseCatalog,
)
from medicitas_analytics.domain.facts import FactCounts
from medicitas_analytics.domain.publications import (
    Publication,
    PublicationId,
    PublicationStatus,
    SwapEntry,
    fact_partition_spec,
)
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import DIM_PROFESSIONAL, FACT_APPOINTMENT
from medicitas_analytics.infrastructure.control import FactRunMetrics, PublicationStateError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RebuildScope:
    """Reprocess scope (precision P1): scheduled months, or the batches whose appointments' months
    are rebuilt. Exactly one of them."""

    months: tuple[str, ...] | None = None
    batch_ids: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if (self.months is None) == (self.batch_ids is None):
            raise ValueError("a rebuild scope has either months or batches")


class FactBuildError(DataError):
    """The planned changes do not reconcile with the staged appointments."""


@dataclass(frozen=True)
class FactBuildResult:
    publication_id: str
    months: tuple[str, ...]
    counts: FactCounts
    stale_quarantined: int


class BuildFacts:
    def __init__(
        self,
        journal: PublicationJournal,
        staged: StagedTables,
        published: PublishedWarehouse,
        store: PublicationStore,
        catalog: WarehouseCatalog,
        stale_records: StaleRecordStore,
        metrics: BuildMetrics,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._journal = journal
        self._staged = staged
        self._published = published
        self._store = store
        self._catalog = catalog
        self._stale_records = stale_records
        self._metrics = metrics
        self._monotonic = monotonic

    def run(self, run_id: str, dag_run_id: str | None = None, publication_id: str | None = None,
            rebuild: RebuildScope | None = None) -> FactBuildResult | None:
        started = self._monotonic()
        publication = self._publication(publication_id)
        if publication is None:
            logger.info("no open publication: nothing to build", extra={"fields": {"run_id": run_id}})
            return None
        pid = publication.publication_id
        if publication.status is PublicationStatus.STAGED:
            self._journal.reopen(pid)

        planner = FactPlanner(published_at=publication.created_at)
        inputs = {
            "staged": self._staged.read(Source.APPOINTMENTS, publication.batch_ids),
            "batch_ids": publication.batch_ids,
            "published": self._published.table(FACT_APPOINTMENT),
            "professionals": self._store.read_table(DIM_PROFESSIONAL, pid),
        }
        plan = planner.plan(**inputs) if rebuild is None else planner.rebuild(
            **inputs, months=rebuild.months, scope_batches=rebuild.batch_ids)
        try:
            if not plan.counts.reconciles:
                raise FactBuildError(f"publication {pid}: {plan.counts.staged} staged appointments but "
                                     f"{plan.counts.classified} classified ({plan.counts})")
            locations = self._store.write_fact_partitions(pid, plan.rows, plan.months)
            self._validate_written(publication, plan)
            stale = sum(self._stale_records.replace(batch_id, plan.stale_of(batch_id))
                        for batch_id in publication.batch_ids)
        finally:
            plan.release()

        entries = [SwapEntry(FACT_APPOINTMENT, spec, self._catalog.partition_location(FACT_APPOINTMENT, spec),
                             locations[month])
                   for month, spec in ((month, fact_partition_spec(month)) for month in plan.months)]
        self._journal.replace_entries(pid, [FACT_APPOINTMENT], entries)
        self._journal.mark_staged(pid)

        self._metrics.record_facts(FactRunMetrics(
            run_id=run_id, dag_run_id=dag_run_id, mode=publication.mode, batch_ids=publication.batch_ids,
            publication_id=pid, counts=plan.counts, duration_seconds=self._monotonic() - started))
        logger.info("fact partitions staged", extra={"fields": {
            "publication_id": pid, "months": list(plan.months), "staged": plan.counts.staged,
            "inserted": plan.counts.inserted, "updated": plan.counts.updated,
            "already_applied": plan.counts.already_applied, "stale": plan.counts.stale,
            "superseded": plan.counts.superseded, "relinked": plan.counts.relinked}})
        return FactBuildResult(pid, plan.months, plan.counts, stale)

    def _publication(self, requested: str | None) -> Publication | None:
        if requested is not None:
            PublicationId.parse(requested)
            publication = self._journal.get(requested)
            if publication is None:
                raise PublicationStateError(f"publication {requested} does not exist")
        else:
            open_publications = self._journal.open_publications()
            if len(open_publications) > 1:
                raise PublicationStateError("several open publications: pass --publication-id")
            publication = open_publications[0] if open_publications else None
            if publication is None:
                return None
        if not publication.status.is_buildable:
            raise PublicationStateError(f"publication {publication.publication_id} is {publication.status.value}")
        if not any(entry.table_name == DIM_PROFESSIONAL for entry in self._journal.entries(publication.publication_id)):
            raise PublicationStateError(f"publication {publication.publication_id} has no dimensions: "
                                        "run build_dimensions first")
        return publication

    def _validate_written(self, publication: Publication, plan: FactPlan) -> None:
        if not plan.months:
            return
        written = self._store.read_fact_partitions(publication.publication_id, plan.months).persist()
        try:
            validate_facts(written, self._exposed_dimensions(publication.publication_id))
        finally:
            written.unpersist()

    def _exposed_dimensions(self, publication_id: str) -> dict[str, DataFrame]:
        """Each referenced dimension as this publication will expose it: its staged version if the
        publication rewrites it, the published one otherwise (static dimensions after the first)."""
        staged_tables = {entry.table_name for entry in self._journal.entries(publication_id)}
        return {
            table: (self._store.read_table(table, publication_id) if table in staged_tables
                    else self._published.table(table))
            for table in set(FOREIGN_KEYS.values())
        }
