"""BuildDimensions and BuildFacts orchestration with test doubles (steps 6.2–6.5; decision D05.2).

The control database, the lake and the metastore are replaced by in-memory doubles; Spark is the
local test session. The real adapters are exercised by tests/integration/test_build_warehouse.py.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions import BuildDimensions
from medicitas_analytics.application.facts import BuildFacts
from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.publications import Publication, PublicationId, PublicationStatus, SwapEntry
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    FACT_APPOINTMENT,
    WAREHOUSE_SCHEMAS,
)
from medicitas_analytics.infrastructure.control import (
    DimensionRunMetrics,
    FactRunMetrics,
    PublicationStateError,
    RawBatchRecord,
)
from warehouse_samples import (
    BATCH_1,
    BATCH_2,
    CLINIC_CR,
    PROFESSIONAL_2,
    appointment,
    clinic,
    professional,
    service,
    specialty,
    staged,
    staged_appointments,
)

pytestmark = pytest.mark.e2("E2-8")

NOW = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
LAKE = "/opt/medicitas/lake/test/warehouse"


def _batch(batch_id: str) -> RawBatchRecord:
    return RawBatchRecord(batch_id=batch_id, mode=ExtractionMode.INCREMENTAL, status=BatchStatus.VALIDATED,
                          snapshot="1:1:", xmin_from=None, xmin_to="1", schema_version=1, record_counts={},
                          files=[], path="/lake", error=None)


class FakeBatches:
    def __init__(self, batch_ids: Sequence[str]) -> None:
        self.batch_ids = list(batch_ids)

    def batches_ready_to_publish(self) -> list[RawBatchRecord]:
        return [_batch(batch_id) for batch_id in self.batch_ids]


class FakeJournal:
    def __init__(self) -> None:
        self.publications: dict[str, Publication] = {}
        self.swap_entries: dict[str, list[SwapEntry]] = {}

    def get(self, publication_id: str) -> Publication | None:
        return self.publications.get(publication_id)

    def open_publications(self) -> list[Publication]:
        return [p for p in self.publications.values() if not p.status.is_terminal]

    def create(self, publication_id, dag_run_id, mode, batch_ids) -> Publication:  # noqa: ANN001
        publication = Publication(publication_id, dag_run_id, mode, tuple(batch_ids), PublicationStatus.PLANNED, NOW)
        self.publications[publication_id] = publication
        self.swap_entries[publication_id] = []
        return publication

    def restart(self, publication_id, dag_run_id, mode, batch_ids) -> Publication:  # noqa: ANN001
        current = self.publications[publication_id]
        if not current.status.is_buildable:
            raise PublicationStateError("not buildable")
        self.publications[publication_id] = replace(current, status=PublicationStatus.PLANNED, mode=mode,
                                                    batch_ids=tuple(batch_ids))
        self.swap_entries[publication_id] = []
        return self.publications[publication_id]

    def _move(self, publication_id: str, expected: PublicationStatus, target: PublicationStatus) -> None:
        current = self.publications[publication_id]
        if current.status is not expected:
            raise PublicationStateError(f"{publication_id} is {current.status}")
        self.publications[publication_id] = replace(current, status=target)

    def reopen(self, publication_id: str) -> None:
        self._move(publication_id, PublicationStatus.STAGED, PublicationStatus.PLANNED)

    def mark_staged(self, publication_id: str) -> None:
        self._move(publication_id, PublicationStatus.PLANNED, PublicationStatus.STAGED)

    def entries(self, publication_id: str) -> list[SwapEntry]:
        return list(self.swap_entries.get(publication_id, []))

    def replace_entries(self, publication_id, table_names, entries) -> None:  # noqa: ANN001
        assert self.publications[publication_id].status is PublicationStatus.PLANNED
        kept = [e for e in self.swap_entries[publication_id] if e.table_name not in table_names]
        self.swap_entries[publication_id] = kept + list(entries)


class FakeStaged:
    def __init__(self, frames: Mapping[Source, DataFrame]) -> None:
        self._frames = frames

    def read(self, source: Source, batch_ids: Sequence[str]) -> DataFrame:
        return self._frames[source].where(F.col("batch_id").isin(*batch_ids))


class FakePublished:
    def __init__(self, spark: SparkSession) -> None:
        self.tables = {name: spark.createDataFrame([], schema) for name, schema in WAREHOUSE_SCHEMAS.items()}

    def table(self, name: str) -> DataFrame:
        return self.tables[name]

    def is_empty(self, name: str) -> bool:
        return self.tables[name].isEmpty()


class FakeStore:
    def __init__(self) -> None:
        self.tables: dict[tuple[str, str], DataFrame] = {}
        self.facts: dict[str, DataFrame] = {}

    def write_table(self, table: str, publication_id: str, rows: DataFrame) -> str:
        self.tables[(table, publication_id)] = rows.localCheckpoint()
        return f"{LAKE}/{table}/pub={publication_id}"

    def read_table(self, table: str, publication_id: str) -> DataFrame:
        return self.tables[(table, publication_id)]

    def write_fact_partitions(self, publication_id, rows, months) -> dict[str, str]:  # noqa: ANN001
        self.facts[publication_id] = rows.localCheckpoint()
        return {month: f"{LAKE}/fact_appointment/scheduled_month={month}/pub={publication_id}" for month in months}

    def read_fact_partitions(self, publication_id, months) -> DataFrame:  # noqa: ANN001
        return self.facts[publication_id].where(F.col("scheduled_month").isin(*months))


class FakeCatalog:
    def __init__(self) -> None:
        self.partitions: dict[str, str] = {}

    def table_location(self, table: str) -> str:
        return f"{LAKE}/{table}/pub=initial"

    def partition_location(self, table: str, partition_spec: str) -> str | None:
        return self.partitions.get(partition_spec)


class FakeStale:
    def __init__(self) -> None:
        self.replaced: dict[str, int] = {}

    def replace(self, batch_id: str, rows: DataFrame) -> int:
        self.replaced[batch_id] = rows.count()
        return self.replaced[batch_id]


class FakeMetrics:
    def __init__(self) -> None:
        self.dimensions: list[DimensionRunMetrics] = []
        self.facts: list[FactRunMetrics] = []

    def record_dimensions(self, metrics: DimensionRunMetrics) -> None:
        self.dimensions.append(metrics)

    def record_facts(self, metrics: FactRunMetrics) -> None:
        self.facts.append(metrics)


class Doubles:
    def __init__(self, spark: SparkSession, batch_ids: Sequence[str] = (BATCH_1,)) -> None:
        self.spark = spark
        self.batches = FakeBatches(batch_ids)
        self.journal = FakeJournal()
        self.published = FakePublished(spark)
        self.store = FakeStore()
        self.catalog = FakeCatalog()
        self.stale = FakeStale()
        self.metrics = FakeMetrics()
        self.staged = FakeStaged({
            Source.APPOINTMENTS: staged_appointments(spark, [
                appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00", professional_id=PROFESSIONAL_2)]),
            Source.CLINICS: staged(spark, Source.CLINICS, [clinic()]),
            Source.PROFESSIONALS: staged(spark, Source.PROFESSIONALS, [professional()]),
            Source.SERVICES: staged(spark, Source.SERVICES, [service()]),
            Source.SPECIALTIES: staged(spark, Source.SPECIALTIES, [specialty()]),
        })

    def dimensions(self) -> BuildDimensions:
        return BuildDimensions(self.spark, self.batches, self.journal, self.staged, self.published, self.store,
                               self.catalog, self.metrics, clock=lambda: NOW)

    def facts(self) -> BuildFacts:
        return BuildFacts(self.journal, self.staged, self.published, self.store, self.catalog, self.stale,
                          self.metrics)


def test_nothing_to_publish_without_staged_batches(spark: SparkSession) -> None:
    doubles = Doubles(spark, batch_ids=())

    assert doubles.dimensions().run("run-1") is None
    assert doubles.facts().run("run-1") is None
    assert doubles.journal.publications == {}


def test_dimensions_open_a_publication_with_one_pending_entry_per_table(spark: SparkSession) -> None:
    """Preparation: one STAGED batch, empty warehouse. Expected: a new PLANNED publication with the
    batch; the five dimensions written (static ones because they are not published yet), each with a
    PENDING entry from its current location to its pub=<id> directory; the inferred professional
    referenced by appointment 2 counted in run_metrics. Requirement: D05.2 (registro de pendientes)."""
    doubles = Doubles(spark)

    result = doubles.dimensions().run("run-1", dag_run_id="dag-1")

    publication = doubles.journal.get(result.publication_id)
    assert str(PublicationId.parse(result.publication_id)).startswith("pub-20261206T120000Z-")
    assert (publication.status, publication.batch_ids, publication.mode) == \
        (PublicationStatus.PLANNED, (BATCH_1,), "incremental")
    entries = {entry.table_name: entry for entry in doubles.journal.entries(result.publication_id)}
    assert set(entries) == {DIM_DATE, DIM_APPOINTMENT_STATUS, DIM_CLINIC, DIM_SERVICE, DIM_PROFESSIONAL}
    clinic_entry = entries[DIM_CLINIC]
    assert (clinic_entry.partition_spec, clinic_entry.old_location, clinic_entry.new_location) == \
        ("", f"{LAKE}/dim_clinic/pub=initial", f"{LAKE}/dim_clinic/pub={result.publication_id}")
    (metrics,) = doubles.metrics.dimensions
    assert (metrics.publication_id, metrics.inferred_members, metrics.batch_ids) == \
        (result.publication_id, 1, (BATCH_1,))


def test_static_dimensions_are_built_only_until_published(spark: SparkSession) -> None:
    doubles = Doubles(spark)
    doubles.published.tables[DIM_DATE] = spark.createDataFrame(
        [(20260101,) + (None,) * 10], WAREHOUSE_SCHEMAS[DIM_DATE])
    doubles.published.tables[DIM_APPOINTMENT_STATUS] = spark.createDataFrame(
        [("booked", "Reservada", 1, False, True)], WAREHOUSE_SCHEMAS[DIM_APPOINTMENT_STATUS])

    result = doubles.dimensions().run("run-1")

    assert result.tables == (DIM_CLINIC, DIM_SERVICE, DIM_PROFESSIONAL)


def test_a_retried_build_reuses_the_open_publication(spark: SparkSession) -> None:
    """A retry while the publication is PLANNED or STAGED starts the same publication over."""
    doubles = Doubles(spark)
    first = doubles.dimensions().run("run-1")
    doubles.facts().run("run-1")

    again = doubles.dimensions().run("run-1")

    assert again.publication_id == first.publication_id
    assert doubles.journal.get(first.publication_id).status is PublicationStatus.PLANNED
    assert {entry.table_name for entry in doubles.journal.entries(first.publication_id)} == \
        {DIM_DATE, DIM_APPOINTMENT_STATUS, DIM_CLINIC, DIM_SERVICE, DIM_PROFESSIONAL}


def test_a_publication_beyond_staged_must_be_recovered_first(spark: SparkSession) -> None:
    doubles = Doubles(spark)
    first = doubles.dimensions().run("run-1")
    doubles.journal.publications[first.publication_id] = replace(
        doubles.journal.get(first.publication_id), status=PublicationStatus.VALIDATED)

    with pytest.raises(PublicationStateError, match="recover it"):
        doubles.dimensions().run("run-2")
    with pytest.raises(PublicationStateError, match="VALIDATED"):
        doubles.facts().run("run-2")


def test_facts_stage_the_affected_partitions_and_mark_the_publication_staged(spark: SparkSession) -> None:
    """Preparation: dimensions built; the batch has appointments in October and November; October
    already exists in the catalog. Expected: one PENDING entry per month (old_location of October,
    NULL for the new November), publication STAGED, counters in run_metrics, R11 file replaced for
    the batch (0 rows). Requirement: E2-8, D05.1, D05.2."""
    doubles = Doubles(spark)
    pid = doubles.dimensions().run("run-1").publication_id
    old_october = f"{LAKE}/fact_appointment/scheduled_month=2026-10/pub=pub-20261101T000000Z-00000000"
    doubles.catalog.partitions["scheduled_month=2026-10"] = old_october

    result = doubles.facts().run("run-1")

    assert result.months == ("2026-10", "2026-11")
    assert doubles.journal.get(pid).status is PublicationStatus.STAGED
    facts = {e.partition_spec: e for e in doubles.journal.entries(pid) if e.table_name == FACT_APPOINTMENT}
    assert {spec: (e.old_location, e.new_location) for spec, e in facts.items()} == {
        "scheduled_month=2026-10": (old_october, f"{LAKE}/fact_appointment/scheduled_month=2026-10/pub={pid}"),
        "scheduled_month=2026-11": (None, f"{LAKE}/fact_appointment/scheduled_month=2026-11/pub={pid}"),
    }
    (metrics,) = doubles.metrics.facts
    assert (metrics.counts.inserted, metrics.counts.partitions_affected, metrics.publication_id) == (2, 2, pid)
    assert doubles.stale.replaced == {BATCH_1: 0}


def test_a_retried_fact_build_on_a_staged_publication_gives_the_same_entries(spark: SparkSession) -> None:
    doubles = Doubles(spark)
    pid = doubles.dimensions().run("run-1").publication_id
    doubles.facts().run("run-1")
    entries = doubles.journal.entries(pid)

    doubles.facts().run("run-1", publication_id=pid)

    assert doubles.journal.entries(pid) == entries
    assert doubles.journal.get(pid).status is PublicationStatus.STAGED


def test_facts_require_the_dimensions_of_the_publication(spark: SparkSession) -> None:
    doubles = Doubles(spark)
    pid = str(PublicationId.new(NOW, token=lambda: "0123abcd"))
    doubles.journal.create(pid, None, "incremental", [BATCH_1])

    with pytest.raises(PublicationStateError, match="run build_dimensions first"):
        doubles.facts().run("run-1")


def test_every_staged_batch_goes_into_the_same_publication(spark: SparkSession) -> None:
    """The publication applies every STAGED batch of the moment; with two of them, both are recorded
    in the journal in extraction order."""
    doubles = Doubles(spark, batch_ids=(BATCH_1, BATCH_2))

    result = doubles.dimensions().run("run-1")

    assert doubles.journal.get(result.publication_id).batch_ids == (BATCH_1, BATCH_2)
    assert CLINIC_CR in {row["tenant_id"] for row in doubles.store.read_table(DIM_CLINIC, result.publication_id)
                         .where(F.col("tenant_id").isNotNull()).collect()}
