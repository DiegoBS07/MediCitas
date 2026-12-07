"""Use case: stage the validated batches into ``medicitas_stage`` (steps 5.3–5.6; decisions D03.1,
D03.3, D03.4, D03.5, D03.6).

Every run stages all VALIDATED batches that are not PUBLISHED yet, in extraction order, or only
``batch_id`` (developers' decision, Etapa 5). Per batch:

1. ``warehouse_apply`` → PENDING: its staging partitions are being (re)written.
2. Dimension sources: typed, validated (generic rules), deduplicated by maximum version.
3. Appointments: clinic time zone from the batch's clinics or the published ``dim_clinic``, local
   dates, rules R01–R10, scope (held/released) and in-batch deduplication.
4. The batch is checked before anything of it is staged: the appointments read must equal the
   manifest count and ``read = valid + rejected + deferred + out_of_scope + duplicate``.
5. One partition per table: ``stg_*`` with the valid records, ``quarantine_records`` with every
   rejected record of every source.
6. Fault point ``stage.after_write``; then ``warehouse_apply`` → STAGED.

Finally the run's counters (appointments only, developers' decision, Etapa 5) go to ``run_metrics``.
A failure leaves the batch PENDING; the next run rewrites the same partitions (idempotent).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path
from typing import Protocol

from pyspark.sql import DataFrame

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.application.staging import AppointmentStaging, SourceStaging, clinic_timezones
from medicitas_analytics.domain.reconciliation import StageCounts
from medicitas_analytics.domain.schemas import QUARANTINE_TABLE, STAGING_TABLES
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.infrastructure.control import (
    ControlRepository,
    RawBatchRecord,
    RunMetricsRepository,
    StageRunMetrics,
)
from medicitas_analytics.infrastructure.faults import FaultInjector, FaultPoint

logger = logging.getLogger(__name__)

# Dimensions first: the appointments need the batch's clinics (time zones, rule R10).
DIMENSION_SOURCES: tuple[Source, ...] = (Source.CLINICS, Source.PROFESSIONALS, Source.SERVICES, Source.SPECIALTIES)


class StagingError(DataError):
    """A batch cannot be staged consistently (counts do not match the manifest or do not reconcile)."""


class RawRecords(Protocol):
    def read(self, source: Source, batch_id: str) -> DataFrame: ...


class PartitionStore(Protocol):
    def replace_partition(self, table: str, batch_id: str, rows: DataFrame) -> Path: ...


class ClinicDirectory(Protocol):
    def timezones(self) -> DataFrame: ...


@dataclass(frozen=True)
class BatchStageResult:
    batch_id: str
    counts: StageCounts
    # Records per outcome of each dimension source (logged; not part of run_metrics).
    dimension_outcomes: dict[str, dict[str, int]] = field(default_factory=dict)


@dataclass(frozen=True)
class StageRunResult:
    run_id: str
    batches: list[BatchStageResult]

    @property
    def counts(self) -> StageCounts:
        return sum((batch.counts for batch in self.batches), StageCounts())


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class StageBatch:
    def __init__(
        self,
        control: ControlRepository,
        metrics: RunMetricsRepository,
        raw_records: RawRecords,
        store: PartitionStore,
        clinics: ClinicDirectory,
        faults: FaultInjector,
        clock: Callable[[], datetime] = utc_now,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._control = control
        self._metrics = metrics
        self._raw_records = raw_records
        self._store = store
        self._clinics = clinics
        self._faults = faults
        self._clock = clock
        self._monotonic = monotonic

    def run(self, run_id: str, dag_run_id: str | None = None, batch_id: str | None = None,
            mode: str | None = None) -> StageRunResult:
        started = self._monotonic()
        batches = self._control.batches_to_stage(batch_id)
        results = [self._stage(batch, position) for position, batch in enumerate(batches, start=1)]
        result = StageRunResult(run_id, results)
        self._metrics.record_staging(StageRunMetrics(
            run_id=run_id,
            dag_run_id=dag_run_id,
            mode=mode or self._run_mode(batches),
            batch_ids=[batch.batch_id for batch in batches],
            counts=result.counts,
            duration_seconds=self._monotonic() - started,
        ))
        return result

    # -- one batch --------------------------------------------------------------------------------
    def _stage(self, batch: RawBatchRecord, position: int) -> BatchStageResult:
        batch_id = batch.batch_id
        self._control.mark_apply_pending(batch_id)
        quarantined_at = self._clock()
        persisted: list[DataFrame] = []
        try:
            staged: dict[Source, DataFrame] = {}
            quarantined: list[DataFrame] = []
            dimension_outcomes: dict[str, dict[str, int]] = {}
            for source in DIMENSION_SOURCES:
                staging = SourceStaging(source)
                classified = staging.classify(self._raw_records.read(source, batch_id)).persist()
                persisted.append(classified)
                staged[source] = staging.staged(classified)
                quarantined.append(staging.quarantined(classified, quarantined_at))
                dimension_outcomes[source.value] = staging.outcome_counts(classified)

            appointments = AppointmentStaging(clinic_timezones(staged[Source.CLINICS], self._clinics.timezones()))
            raw_appointments = self._raw_records.read(Source.APPOINTMENTS, batch_id)
            classified = appointments.classify(raw_appointments).persist()
            persisted.append(classified)
            counts = appointments.measure(raw_appointments, classified)
            self._check(batch, counts)
            staged[Source.APPOINTMENTS] = appointments.staged(classified)
            quarantined.append(appointments.quarantined(classified, quarantined_at))

            for source, rows in staged.items():
                self._store.replace_partition(STAGING_TABLES[source], batch_id, rows)
            self._store.replace_partition(QUARANTINE_TABLE, batch_id, reduce(DataFrame.unionByName, quarantined))
            self._faults.reached(FaultPoint.STAGE_AFTER_WRITE, position)
            self._control.mark_apply_staged(batch_id)
        finally:
            for frame in persisted:
                frame.unpersist()

        logger.info("batch staged", extra={"fields": {
            "batch_id": batch_id, "appointments": asdict(counts), "dimensions": dimension_outcomes}})
        return BatchStageResult(batch_id, counts, dimension_outcomes)

    @staticmethod
    def _check(batch: RawBatchRecord, counts: StageCounts) -> None:
        expected = batch.record_counts.get(Source.APPOINTMENTS.value)
        if counts.read != expected:
            raise StagingError(f"batch {batch.batch_id}: read {counts.read} appointments, manifest says {expected}")
        if not counts.reconciles:
            raise StagingError(f"batch {batch.batch_id}: {counts.read} appointments read but {counts.classified} "
                               f"classified ({asdict(counts)})")

    @staticmethod
    def _run_mode(batches: Sequence[RawBatchRecord]) -> str:
        """The batches' extraction mode ("initial", "incremental", ...), or several joined by ","."""
        return ",".join(sorted({batch.mode.value for batch in batches})) or "none"

