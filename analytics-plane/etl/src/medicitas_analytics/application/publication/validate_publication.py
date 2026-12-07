"""Use case: validate a staged publication before anything becomes visible (step 7.1; D05.2, D06.6).

1. The publication is the one given or the only open one; it must be STAGED (VALIDATED → already
   done, nothing to repeat).
2. Build the meta tables it will publish (``load_status``, ``pipeline_runs``) in
   ``meta/<table>/pub=<id>/`` and record their PENDING journal entries, so every directory the swaps
   need exists before the publication can be rolled forward.
3. Check the publication as it will be exposed (``checks.py``), reading what was written.
4. VALIDATED, or FAILED with the violations (nothing was swapped: the visible warehouse is untouched;
   the batches stay STAGED and the next run builds a new publication).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.application.publication.checks import PartitionCount, check_publication
from medicitas_analytics.application.publication.meta import build_load_status, build_pipeline_runs
from medicitas_analytics.application.publication.ports import PublicationJournal
from medicitas_analytics.application.publication.publish import select_publication
from medicitas_analytics.application.warehouse_ports import PublicationStore, StagedTables, WarehouseCatalog
from medicitas_analytics.domain.publications import Publication, PublicationStatus, RunSummary, SwapEntry
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import (
    DIM_CLINIC,
    DIMENSION_KEYS,
    FACT_APPOINTMENT,
    LOAD_STATUS,
    META_SCHEMAS,
    PIPELINE_RUNS,
)
from medicitas_analytics.infrastructure.control import PublicationStateError

logger = logging.getLogger(__name__)

META_TABLES: tuple[str, ...] = tuple(META_SCHEMAS)


class PublicationValidationError(DataError):
    """The publication breaks a check; it was marked FAILED and nothing was published."""


class PublishedTables(Protocol):
    def table(self, name: str) -> DataFrame: ...

    def gate_states(self) -> list[str]: ...


class PublicationRuns(Protocol):
    def runs_of_publication(self, publication_id: str) -> list[RunSummary]: ...


@dataclass(frozen=True)
class ValidationResult:
    publication_id: str
    already_validated: bool
    partitions: tuple[PartitionCount, ...] = ()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ValidatePublication:
    def __init__(self, spark: SparkSession, journal: PublicationJournal, published: PublishedTables,
                 store: PublicationStore, staged: StagedTables, catalog: WarehouseCatalog, runs: PublicationRuns,
                 clock: Callable[[], datetime] = utc_now, monotonic: Callable[[], float] = time.monotonic) -> None:
        self._spark = spark
        self._journal = journal
        self._published = published
        self._store = store
        self._staged = staged
        self._catalog = catalog
        self._runs = runs
        self._clock = clock
        self._monotonic = monotonic

    def run(self, publication_id: str | None = None) -> ValidationResult | None:
        started = self._monotonic()
        publication = select_publication(self._journal, publication_id)
        if publication is None:
            logger.info("no open publication: nothing to validate")
            return None
        pid = publication.publication_id
        if publication.status is PublicationStatus.VALIDATED:
            return ValidationResult(pid, already_validated=True)
        if publication.status is not PublicationStatus.STAGED:
            raise PublicationStateError(f"publication {pid} is {publication.status.value}: only a STAGED "
                                        "publication can be validated")

        dimensions = self._exposed_dimensions(pid)
        load_status = self._write_meta(publication, dimensions[DIM_CLINIC])
        months = staged_months(self._journal.entries(pid))
        staged_rows = self._store.read_fact_partitions(pid, months).persist() if months else None
        try:
            check = check_publication(
                published_fact=self._published.table(FACT_APPOINTMENT),
                staged_rows=staged_rows if staged_rows is not None
                else self._published.table(FACT_APPOINTMENT).limit(0),
                months=months,
                staged_keys=self._staged.read(Source.APPOINTMENTS, publication.batch_ids),
                dimensions=dimensions,
                gate_states=self._published.gate_states(),
                load_status=load_status,
            )
        finally:
            if staged_rows is not None:
                staged_rows.unpersist()

        if not check.valid:
            error = "; ".join(check.violations)
            self._journal.advance(pid, [PublicationStatus.STAGED], PublicationStatus.FAILED, error=error)
            raise PublicationValidationError(f"publication {pid} failed validation: {error}")
        self._journal.advance(pid, [PublicationStatus.STAGED], PublicationStatus.VALIDATED)
        logger.info("publication validated", extra={"fields": {
            "publication_id": pid, "months": months, "duration_seconds": round(self._monotonic() - started, 3),
            "partitions": [vars(count) for count in check.partitions]}})
        return ValidationResult(pid, already_validated=False, partitions=check.partitions)

    def _exposed_dimensions(self, publication_id: str) -> dict[str, DataFrame]:
        """Each dimension as the publication will expose it: staged if it rewrites it, else published."""
        staged = {entry.table_name for entry in self._journal.entries(publication_id)}
        return {table: (self._store.read_table(table, publication_id) if table in staged
                        else self._published.table(table)) for table in DIMENSION_KEYS}

    def _write_meta(self, publication: Publication, clinics: DataFrame) -> DataFrame:
        pid = publication.publication_id
        completed_at = self._clock()
        frames = {
            LOAD_STATUS: build_load_status(clinics, pid, completed_at, publication.batch_ids),
            PIPELINE_RUNS: build_pipeline_runs(self._spark, self._published.table(PIPELINE_RUNS),
                                               self._runs.runs_of_publication(pid), pid, completed_at),
        }
        entries: list[SwapEntry] = []
        for table, rows in frames.items():
            location = self._store.write_table(table, pid, rows)
            entries.append(SwapEntry(table, "", self._catalog.table_location(table), location))
        self._journal.replace_entries(pid, META_TABLES, entries)
        return self._store.read_table(LOAD_STATUS, pid)


def staged_months(entries: Sequence[SwapEntry]) -> list[str]:
    return sorted(entry.partition_spec.split("=", 1)[1] for entry in entries if entry.table_name == FACT_APPOINTMENT)
