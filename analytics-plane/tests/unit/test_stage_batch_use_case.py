"""StageBatch orchestration with test doubles (steps 5.3 and 5.6; decision D03.1; E2-5).

The lake, the metastore and the control database are replaced by in-memory doubles; Spark is the
local test session. The real adapters are exercised by tests/integration/test_stage_batch.py.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.application.stage_batch import StageBatch, StagingError
from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.schemas import QUARANTINE_TABLE, STAGING_TABLES
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.infrastructure.control import RawBatchRecord, StageRunMetrics
from medicitas_analytics.infrastructure.faults import (
    ConfiguredFaultInjector,
    FaultSetting,
    InjectedFault,
    NoOpFaultInjector,
)
from staging_samples import appointment, clinic, professional, service, specialty

pytestmark = pytest.mark.e2("E2-5")

FIRST = "initial-20261205T100000Z-100"
SECOND = "incremental-20261205T110000Z-120"
ALL_TABLES = {*STAGING_TABLES.values(), QUARANTINE_TABLE}


def _batch(batch_id: str, appointments: int) -> RawBatchRecord:
    return RawBatchRecord(
        batch_id=batch_id, mode=ExtractionMode(batch_id.split("-")[0]), status=BatchStatus.VALIDATED,
        snapshot="100:100:", xmin_from=None, xmin_to="100", schema_version=1,
        record_counts={"appointments": appointments, "clinics": 1, "professionals": 1, "services": 1, "specialties": 1},
        files=[], path="/lake/test/raw", error=None,
    )


class FakeControl:
    def __init__(self, batches: Sequence[RawBatchRecord]) -> None:
        self._batches = list(batches)
        self.events: list[tuple[str, str]] = []

    def batches_to_stage(self, batch_id: str | None = None) -> list[RawBatchRecord]:
        return [batch for batch in self._batches if batch_id in (None, batch.batch_id)]

    def mark_apply_pending(self, batch_id: str) -> None:
        self.events.append(("PENDING", batch_id))

    def mark_apply_staged(self, batch_id: str) -> None:
        self.events.append(("STAGED", batch_id))


class FakeMetrics:
    def __init__(self) -> None:
        self.recorded: list[StageRunMetrics] = []

    def record_staging(self, metrics: StageRunMetrics) -> None:
        self.recorded.append(metrics)


class FakeRawRecords:
    def __init__(self, build, records: Mapping[str, Mapping[Source, list[Any]]]) -> None:
        self._build = build
        self._records = records

    def read(self, source: Source, batch_id: str) -> DataFrame:
        return self._build(source, self._records[batch_id][source])


class FakeStore:
    def __init__(self) -> None:
        self.rows: dict[tuple[str, str], int] = {}

    def replace_partition(self, table: str, batch_id: str, rows: DataFrame) -> Path:
        self.rows[(table, batch_id)] = rows.count()
        return Path("/lake/test") / table / f"batch_id={batch_id}"


class FakeClinics:
    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark

    def timezones(self) -> DataFrame:
        return self._spark.createDataFrame([], "tenant_id string, timezone string")


def _records(*appointments: dict[str, Any]) -> dict[Source, list[Any]]:
    return {Source.APPOINTMENTS: list(appointments), Source.CLINICS: [clinic()], Source.PROFESSIONALS: [professional()],
            Source.SERVICES: [service()], Source.SPECIALTIES: [specialty()]}


@pytest.fixture
def doubles(spark: SparkSession, raw_frame):  # noqa: ANN201 - builds the use case and exposes its doubles
    def build(batches: Sequence[RawBatchRecord], records: Mapping[str, Mapping[Source, list[Any]]], faults=None):
        control, metrics, store = FakeControl(batches), FakeMetrics(), FakeStore()
        use_case = StageBatch(control, metrics, FakeRawRecords(raw_frame, records), store, FakeClinics(spark),
                              faults or NoOpFaultInjector())
        return use_case, control, metrics, store

    return build


def test_batch_is_staged_and_its_counts_recorded(doubles) -> None:
    """Preparation: a batch with 2 valid appointments, 1 rejected and 1 held. Expected: one
    partition per table (valid rows in stg_*, the rejection in quarantine), PENDING → STAGED and
    the run's counters in run_metrics."""
    use_case, control, metrics, store = doubles([_batch(FIRST, 4)], {FIRST: _records(
        appointment(1), appointment(2), appointment(3, version=0), appointment(4, status="held"))})

    result = use_case.run("run-1", dag_run_id="manual__1")

    assert {table for table, _ in store.rows} == ALL_TABLES
    assert store.rows[("stg_appointments", FIRST)] == 2
    assert store.rows[(QUARANTINE_TABLE, FIRST)] == 1
    assert control.events == [("PENDING", FIRST), ("STAGED", FIRST)]
    [recorded] = metrics.recorded
    assert (recorded.run_id, recorded.dag_run_id, recorded.mode, list(recorded.batch_ids)) \
        == ("run-1", "manual__1", "initial", [FIRST])
    assert (recorded.counts.read, recorded.counts.valid, recorded.counts.rejected, recorded.counts.deferred) \
        == (4, 2, 1, 1)
    assert result.counts == recorded.counts


def test_fault_after_write_leaves_the_batch_pending(doubles) -> None:
    """Preparation: fault point stage.after_write. Expected: the partitions are written but the batch
    stays PENDING (never STAGED) and no metrics are recorded; the next run rewrites them (step 5.6)."""
    faults = ConfiguredFaultInjector(FaultSetting.parse("stage.after_write"), ExecutionSpace.TEST)
    use_case, control, metrics, store = doubles([_batch(FIRST, 1)], {FIRST: _records(appointment(1))}, faults)

    with pytest.raises(InjectedFault):
        use_case.run("run-1")

    assert {table for table, _ in store.rows} == ALL_TABLES
    assert control.events == [("PENDING", FIRST)]
    assert metrics.recorded == []


def test_fault_counts_batches_in_extraction_order(doubles) -> None:
    faults = ConfiguredFaultInjector(FaultSetting.parse("stage.after_write:2"), ExecutionSpace.TEST)
    records = {FIRST: _records(appointment(1)), SECOND: _records(appointment(2))}
    use_case, control, _, _ = doubles([_batch(FIRST, 1), _batch(SECOND, 1)], records, faults)

    with pytest.raises(InjectedFault):
        use_case.run("run-1")

    assert control.events == [("PENDING", FIRST), ("STAGED", FIRST), ("PENDING", SECOND)]


def test_count_different_from_the_manifest_stages_nothing(doubles) -> None:
    """Expected: a batch whose appointments differ from its manifest count fails before any write."""
    use_case, control, metrics, store = doubles([_batch(FIRST, 5)], {FIRST: _records(appointment(1))})

    with pytest.raises(StagingError, match="manifest says 5"):
        use_case.run("run-1")

    assert store.rows == {} and control.events == [("PENDING", FIRST)] and metrics.recorded == []


def test_several_batches_add_up_in_one_run(doubles) -> None:
    records = {FIRST: _records(appointment(1), appointment(2)), SECOND: _records(appointment(1, version=2))}
    use_case, _, metrics, _ = doubles([_batch(FIRST, 2), _batch(SECOND, 1)], records)

    result = use_case.run("run-1")

    assert [batch.batch_id for batch in result.batches] == [FIRST, SECOND]
    assert (metrics.recorded[0].counts.read, metrics.recorded[0].counts.valid) == (3, 3)
    assert metrics.recorded[0].mode == "incremental,initial"
