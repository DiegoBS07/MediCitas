"""Use case: build the dimensions of the next publication (steps 6.1–6.3; decisions D04.2–D04.8, D05.2).

1. The batches to publish are the STAGED ones, in extraction order. None → nothing to do.
2. Open the publication (PLANNED). A buildable publication that is still open (PLANNED/STAGED, e.g. a
   retried task) is reused and starts over; one that already went further (VALIDATED or later) must
   be recovered first (Etapa 7), so the build refuses to start.
3. Build ``dim_clinic``, ``dim_service`` (SCD1) and ``dim_professional`` (SCD2) from the published
   dimensions and the staged batches, with inferred members for every key the batches' appointments
   reference; ``dim_date`` and ``dim_appointment_status`` only while they are not published yet.
4. Write each one to ``warehouse/<table>/pub=<publication_id>/`` and validate what was written
   (step 6.3). An invalid dimension aborts the build: its directories are never referenced.
5. Record one PENDING journal entry per table (``old_location`` = what the catalog points at now) and
   the run's counters. The facts are built next (``BuildFacts``), which marks the publication STAGED.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.professional import build_dim_professional
from medicitas_analytics.application.dimensions.scd1 import build_dim_clinic, build_dim_service
from medicitas_analytics.application.dimensions.specialties import specialty_names
from medicitas_analytics.application.dimensions.static import build_dim_appointment_status, build_dim_date
from medicitas_analytics.application.dimensions.validation import validate_dimensions
from medicitas_analytics.application.warehouse_ports import (
    BuildMetrics,
    PublicationJournal,
    PublicationStore,
    PublishedWarehouse,
    ReadyBatches,
    StagedTables,
    WarehouseCatalog,
)
from medicitas_analytics.domain.publications import Publication, PublicationId, SwapEntry
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    REBUILT_DIMENSIONS,
    STATIC_DIMENSIONS,
)
from medicitas_analytics.infrastructure.control import DimensionRunMetrics, PublicationStateError, RawBatchRecord

logger = logging.getLogger(__name__)

DIMENSION_TABLES: tuple[str, ...] = (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS)
_STATIC_BUILDERS: dict[str, Callable[[SparkSession], DataFrame]] = {
    DIM_DATE: build_dim_date,
    DIM_APPOINTMENT_STATUS: build_dim_appointment_status,
}


@dataclass(frozen=True)
class DimensionBuildResult:
    publication_id: str
    batch_ids: tuple[str, ...]
    tables: tuple[str, ...]
    inferred_members: int


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def run_mode(batches: Sequence[RawBatchRecord]) -> str:
    """The batches' extraction mode, or several joined by "," (same convention as the staging)."""
    return ",".join(sorted({batch.mode.value for batch in batches})) or "none"


class BuildDimensions:
    def __init__(
        self,
        spark: SparkSession,
        batches: ReadyBatches,
        journal: PublicationJournal,
        staged: StagedTables,
        published: PublishedWarehouse,
        store: PublicationStore,
        catalog: WarehouseCatalog,
        metrics: BuildMetrics,
        clock: Callable[[], datetime] = utc_now,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._spark = spark
        self._batches = batches
        self._journal = journal
        self._staged = staged
        self._published = published
        self._store = store
        self._catalog = catalog
        self._metrics = metrics
        self._clock = clock
        self._monotonic = monotonic

    def run(self, run_id: str, dag_run_id: str | None = None, publication_id: str | None = None,
            mode: str | None = None, batch_ids: Sequence[str] | None = None) -> DimensionBuildResult | None:
        """``batch_ids``: apply these already staged or published batches instead of the STAGED ones
        (``mode=reprocess``, precision P1); an empty sequence means every applied batch."""
        started = self._monotonic()
        batches = (self._batches.batches_ready_to_publish() if batch_ids is None
                   else self._batches.applied_batches(batch_ids or None))
        if not batches:
            logger.info("no staged batches to publish", extra={"fields": {"run_id": run_id}})
            return None
        batch_ids = tuple(batch.batch_id for batch in batches)
        mode = mode or run_mode(batches)
        publication = self._open(publication_id, dag_run_id, mode, batch_ids)
        pid = publication.publication_id

        written: dict[str, DataFrame] = {}
        entries: list[SwapEntry] = []
        for table, rows in self._build(batch_ids).items():
            location = self._store.write_table(table, pid, rows)
            written[table] = self._store.read_table(table, pid)
            entries.append(SwapEntry(table, "", self._catalog.table_location(table), location))
        validate_dimensions(written)
        inferred = sum(written[table].where(F.col("is_inferred")).count() for table in REBUILT_DIMENSIONS)
        self._journal.replace_entries(pid, DIMENSION_TABLES, entries)

        self._metrics.record_dimensions(DimensionRunMetrics(
            run_id=run_id, dag_run_id=dag_run_id, mode=mode, batch_ids=batch_ids, publication_id=pid,
            inferred_members=inferred, duration_seconds=self._monotonic() - started))
        result = DimensionBuildResult(pid, batch_ids, tuple(written), inferred)
        logger.info("dimensions staged", extra={"fields": {
            "publication_id": pid, "batch_ids": list(batch_ids), "tables": list(result.tables),
            "inferred_members": inferred}})
        return result

    # -- publication ----------------------------------------------------------------------------------
    def _open(self, requested: str | None, dag_run_id: str | None, mode: str,
              batch_ids: Sequence[str]) -> Publication:
        if requested is not None:
            PublicationId.parse(requested)  # only well-formed ids reach a path or the journal
        open_publications = self._journal.open_publications()
        if requested is None:
            reusable = open_publications[0] if open_publications else None
        else:
            reusable = next((p for p in open_publications if p.publication_id == requested), None)
        blocking = [p for p in open_publications if reusable is None or p.publication_id != reusable.publication_id]
        if blocking:
            raise PublicationStateError(f"publication {blocking[0].publication_id} is {blocking[0].status.value}: "
                                        "recover it before building another one")
        if reusable is None:
            if requested is not None and self._journal.get(requested) is not None:
                raise PublicationStateError(f"publication {requested} is already finished")
            new_id = requested or str(PublicationId.new(self._clock()))
            return self._journal.create(new_id, dag_run_id, mode, batch_ids)
        if not reusable.status.is_buildable:
            raise PublicationStateError(f"publication {reusable.publication_id} is {reusable.status.value}: "
                                        "recover it before building again")
        return self._journal.restart(reusable.publication_id, dag_run_id, mode, batch_ids)

    # -- dimensions -----------------------------------------------------------------------------------
    def _build(self, batch_ids: Sequence[str]) -> dict[str, DataFrame]:
        appointments = self._staged.read(Source.APPOINTMENTS, batch_ids)
        published = {table: self._published.table(table) for table in REBUILT_DIMENSIONS}
        names = specialty_names(self._staged.read(Source.SPECIALTIES, batch_ids), batch_ids,
                                published[DIM_SERVICE], published[DIM_PROFESSIONAL])
        dimensions = {
            table: build(self._spark)
            for table, build in _STATIC_BUILDERS.items() if self._published.is_empty(table)
        }
        dimensions[DIM_CLINIC] = build_dim_clinic(
            self._spark, published[DIM_CLINIC], self._staged.read(Source.CLINICS, batch_ids), batch_ids,
            appointments.select("tenant_id"))
        dimensions[DIM_SERVICE] = build_dim_service(
            self._spark, published[DIM_SERVICE], self._staged.read(Source.SERVICES, batch_ids), batch_ids,
            appointments.select("tenant_id", "service_id"), names)
        dimensions[DIM_PROFESSIONAL] = build_dim_professional(
            self._spark, published[DIM_PROFESSIONAL], self._staged.read(Source.PROFESSIONALS, batch_ids), batch_ids,
            appointments.select("tenant_id", "professional_id"), names)
        return dimensions
