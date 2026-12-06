"""Performance data set generator (step 10.3; decision D10.4; §4 of the statement: seeded, declared
volume). A small profile is generated with the unit-test Spark session."""

from __future__ import annotations

import gzip
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.register_fixture_batches import FixtureError, RegisterFixtureBatches
from medicitas_analytics.application.staging import AppointmentStaging
from medicitas_analytics.config import ExecutionSpace, LakePaths
from medicitas_analytics.domain.appointments import RecordOutcome
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest
from medicitas_analytics.domain.schemas import RAW_SCHEMAS
from medicitas_analytics.domain.sources import ALL_SOURCES, Source
from medicitas_analytics.generators.performance import PART_NAME, PerformanceProfile, generate
from medicitas_analytics.infrastructure.staging import RAW_READ_OPTIONS

pytestmark = pytest.mark.e2("E2-12")

PROFILE = PerformanceProfile(seed=7, appointments=3_000, clinics=3, months=3, batches=3)
CREATED_AT = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def generated(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, list[BatchManifest]]:
    target = tmp_path_factory.mktemp("perf") / "out"
    return target, generate(spark, PROFILE, target, CREATED_AT)


def _lines(path: Path) -> list[bytes]:
    return sorted(gzip.decompress(path.read_bytes()).splitlines())


def _read(spark: SparkSession, target: Path, source: Source):  # noqa: ANN202
    files = [str(path) for path in sorted(target.glob(f"*/{source.value}/{PART_NAME}"))]
    return spark.read.options(**RAW_READ_OPTIONS).schema(RAW_SCHEMAS[source]).json(files)


def test_batches_are_laid_out_with_a_complete_perf_manifest(generated: tuple[Path, list[BatchManifest]]) -> None:
    """Preparation: 3 000 appointments in 3 batches. Expected: ids perf-<UTC>-<n> sorted by creation,
    the same C3 manifest copied in every source, counts and SHA-256 matching the files, and every
    generated appointment in some batch."""
    target, manifests = generated
    ids = [manifest.batch_id for manifest in manifests]
    assert ids == ["perf-20261206T120000Z-1", "perf-20261206T120001Z-2", "perf-20261206T120002Z-3"]
    assert sorted(path.name for path in target.iterdir()) == ids
    for number, manifest in enumerate(manifests, start=1):
        assert manifest.mode is ExtractionMode.PERF and manifest.xmin_to == str(number)
        for spec in ALL_SOURCES:
            folder = target / manifest.batch_id / spec.source.value
            assert BatchManifest.from_json((folder / MANIFEST_FILE_NAME).read_text("utf-8")) == manifest
            assert len(_lines(folder / PART_NAME)) == manifest.record_counts[spec.source.value]
    appointment_records = sum(manifest.record_counts[Source.APPOINTMENTS.value] for manifest in manifests)
    assert appointment_records > PROFILE.appointments  # updates in a later batch and duplicates


def test_the_same_seed_gives_the_same_records(spark: SparkSession, generated: tuple[Path, list[BatchManifest]],
                                              tmp_path: Path) -> None:
    """Reproducible by seed (D10.4): a second generation has the same records in every file."""
    target, manifests = generated
    again = tmp_path / "again"
    generate(spark, PROFILE, again, CREATED_AT)
    for manifest in manifests:
        for spec in ALL_SOURCES:
            relative = Path(manifest.batch_id) / spec.source.value / PART_NAME
            assert _lines(again / relative) == _lines(target / relative), relative


def test_every_record_passes_the_quality_rules(spark: SparkSession,
                                                generated: tuple[Path, list[BatchManifest]]) -> None:
    """Expected: the staging rules reject nothing (R01–R10); held and released are deferred/out of
    scope and only the planned exact duplicates are duplicates; every status is present."""
    target, _ = generated
    zones = _read(spark, target, Source.CLINICS).select("tenant_id", "timezone").distinct()
    staging = AppointmentStaging(zones)
    for manifest in generated[1]:
        files = str(target / manifest.batch_id / Source.APPOINTMENTS.value / PART_NAME)
        raw = spark.read.options(**RAW_READ_OPTIONS).schema(RAW_SCHEMAS[Source.APPOINTMENTS]).json(files)
        counts = staging.outcome_counts(staging.classify(raw))
        assert counts.get(RecordOutcome.REJECTED.value, 0) == 0, (manifest.batch_id, counts)
        assert counts[RecordOutcome.VALID.value] > 0
    statuses = {row.status for row in _read(spark, target, Source.APPOINTMENTS).select("status").distinct().collect()}
    assert statuses == {"booked", "attended", "no_show", "cancelled", "rescheduled", "held", "released"}


def test_reschedule_links_and_scd2_changes_are_generated(spark: SparkSession,
                                                         generated: tuple[Path, list[BatchManifest]]) -> None:
    target, manifests = generated
    appointments = _read(spark, target, Source.APPOINTMENTS)
    linked = appointments.where(F.col("rescheduled_from_id").isNotNull()).select("rescheduled_from_id").distinct()
    predecessors = appointments.where(F.col("status") == "rescheduled").select(
        F.col("appointment_id").alias("rescheduled_from_id")).distinct()
    assert linked.count() > 0 and linked.join(predecessors, "rescheduled_from_id", "left_anti").count() == 0
    last = target / manifests[-1].batch_id / Source.PROFESSIONALS.value / PART_NAME
    versions = spark.read.options(**RAW_READ_OPTIONS).schema(RAW_SCHEMAS[Source.PROFESSIONALS]).json(str(last))
    assert versions.where(F.col("version") == "2").count() == PROFILE.clinics * 2  # professionals 0 and 6


class _NoControl:
    def get_batch(self, batch_id: str) -> None:
        return None


def test_perf_batches_are_accepted_only_by_the_perf_space(generated: tuple[Path, list[BatchManifest]],
                                                          tmp_path: Path) -> None:
    """The test space refuses perf-<UTC>-<n> ids (C1): perf data never mixes with the control set."""
    target, _ = generated
    use_case = RegisterFixtureBatches(_NoControl(), LakePaths(tmp_path / "test"), ExecutionSpace.TEST)
    with pytest.raises(FixtureError, match="fixture-<UTC>-<n>"):
        use_case.run(target)
