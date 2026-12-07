"""SCD type 2 of ``dim_professional`` (step 6.2; decisions D04.3, D04.6, D04.8; section 5; R7).

Each test builds the dimension from a published state and staged professionals, exactly as the
``build_dimensions`` job does, and checks versions, validity intervals, keys and the current flag.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.professional import build_dim_professional
from medicitas_analytics.application.dimensions.specialties import specialty_names
from medicitas_analytics.application.dimensions.validation import dimension_violations
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.surrogate_keys import professional_key
from medicitas_analytics.domain.warehouse import (
    DIM_PROFESSIONAL,
    DIM_PROFESSIONAL_SCHEMA,
    PENDING_LABEL,
    UNKNOWN_KEY,
    valid_from_origin,
)
from warehouse_samples import (
    BATCH_1,
    BATCH_2,
    CLINIC_CR,
    PROFESSIONAL,
    PROFESSIONAL_2,
    SPECIALTY,
    SPECIALTY_2,
    empty,
    professional,
    specialty,
    staged,
)

pytestmark = [pytest.mark.scd2, pytest.mark.e2("E2-7"), pytest.mark.e2("E2-8")]

ORIGIN = "0001-01-01 00:00:00"
OPEN = "9999-12-31 00:00:00"
NAMES = [specialty(specialty_id=SPECIALTY, name="Medicina general"),
         specialty(specialty_id=SPECIALTY_2, name="Pediatría")]


def _build(spark: SparkSession, published: DataFrame, rows: Sequence[dict[str, Any]],
           batch_ids: Sequence[str] = (BATCH_1,), referenced: Sequence[tuple[str, str]] = ()) -> DataFrame:
    names = specialty_names(staged(spark, Source.SPECIALTIES, [{**name, "batch_id": batch_ids[-1]} for name in NAMES]),
                            batch_ids, published)
    references = spark.createDataFrame(list(referenced), "tenant_id string, professional_id string")
    staged_rows = staged(spark, Source.PROFESSIONALS, rows) if rows else staged(spark, Source.PROFESSIONALS, [])
    return build_dim_professional(spark, published, staged_rows, batch_ids, references, names).persist()


def _versions(dimension: DataFrame, professional_id: str = PROFESSIONAL) -> list[dict[str, Any]]:
    """Versions of one professional, oldest first, instants as UTC text."""
    return [row.asDict() for row in dimension.where(F.col("professional_id") == professional_id).select(
        "professional_key", "specialty_id", "specialty_name", "display_name", "status",
        F.col("valid_from_utc").cast("string").alias("valid_from"),
        F.col("valid_to_utc").cast("string").alias("valid_to"),
        "is_current", "source_version", "is_inferred",
    ).orderBy("valid_from_utc").collect()]


def _all_rows(dimension: DataFrame) -> list[tuple[Any, ...]]:
    """Every row (special members included), instants as UTC text, in a stable order."""
    text = [F.col(name).cast("string") if name.endswith("_utc") else F.col(name)
            for name in DIM_PROFESSIONAL_SCHEMA.fieldNames()]
    return sorted((tuple(row) for row in dimension.select(*text).collect()), key=repr)


def _key(spark: SparkSession, valid_from: str, professional_id: str = PROFESSIONAL) -> int:
    start = valid_from_origin() if valid_from == ORIGIN else F.lit(valid_from).cast("timestamp")
    return spark.range(1).select(professional_key(F.lit(CLINIC_CR), F.lit(professional_id), start)).first()[0]


def _first_version(spark: SparkSession) -> DataFrame:
    return _build(spark, empty(spark, DIM_PROFESSIONAL), [professional(version=1)])


def _after_specialty_change(spark: SparkSession) -> DataFrame:
    return _build(spark, _first_version(spark),
                  [professional(batch_id=BATCH_2, version=2, specialty_id=SPECIALTY_2,
                                replicated_at="2026-11-01T12:00:00+00:00")], batch_ids=(BATCH_2,))


def test_first_observation_opens_one_version_covering_all_history(spark: SparkSession) -> None:
    """Preparation: empty dimension, one staged professional. Expected: one current version
    [0001-01-01, 9999-12-31), key = hash(tenant, id, valid_from), specialty name of the catalog,
    plus the unknown member (-2). Requirement: section 5 (key per version, validity, current flag)."""
    dimension = _first_version(spark)

    assert _versions(dimension) == [{
        "professional_key": _key(spark, ORIGIN), "specialty_id": SPECIALTY, "specialty_name": "Medicina general",
        "display_name": "Dra. Prueba", "status": "active", "valid_from": ORIGIN, "valid_to": OPEN,
        "is_current": True, "source_version": 1, "is_inferred": False,
    }]
    assert dimension.where(F.col("professional_key") == UNKNOWN_KEY).count() == 1
    assert dimension_violations({DIM_PROFESSIONAL: dimension}) == []


def test_specialty_change_closes_the_current_version_at_replicated_at(spark: SparkSession) -> None:
    """Preparation: a published version, then version 2 with another specialty replicated at
    2026-11-01T12:00Z. Expected: the first version keeps its key and ends at that instant; a new
    current version starts there with its own key; contiguous, without overlap. Requirement:
    section 5, R7."""
    dimension = _after_specialty_change(spark)
    change = "2026-11-01 12:00:00"

    versions = _versions(dimension)
    assert [(v["specialty_id"], v["valid_from"], v["valid_to"], v["is_current"]) for v in versions] == [
        (SPECIALTY, ORIGIN, change, False), (SPECIALTY_2, change, OPEN, True)]
    assert [v["professional_key"] for v in versions] == [_key(spark, ORIGIN), _key(spark, change)]
    assert [v["specialty_name"] for v in versions] == ["Medicina general", "Pediatría"]
    assert [v["source_version"] for v in versions] == [1, 2]
    assert dimension_violations({DIM_PROFESSIONAL: dimension}) == []


def test_repeating_the_change_does_not_create_a_version(spark: SparkSession) -> None:
    """Preparation: after the change, version 3 arrives with the same specialty (and the same change
    again in a later batch). Expected: still two versions, keys unchanged; the current version
    records source_version 3. Requirement: section 5 ("repetir el cambio no crea otra versión")."""
    changed = _after_specialty_change(spark)
    keys_before = [v["professional_key"] for v in _versions(changed)]

    repeated = _build(spark, changed, [professional(batch_id=BATCH_1, version=3, specialty_id=SPECIALTY_2,
                                                    replicated_at="2026-11-05T00:00:00+00:00")])

    versions = _versions(repeated)
    assert [v["professional_key"] for v in versions] == keys_before
    assert [v["source_version"] for v in versions] == [1, 3]


def test_name_and_status_are_type_1_over_every_version(spark: SparkSession) -> None:
    """Preparation: after the change, version 3 with the same specialty but another display name and
    status. Expected: no new version; both versions show the new name and status. Requirement:
    section 5 (documented hybrid: SCD1 for the other attributes)."""
    renamed = _build(spark, _after_specialty_change(spark),
                     [professional(version=3, specialty_id=SPECIALTY_2, display_name="Dra. Renombrada",
                                   status="inactive")])

    versions = _versions(renamed)
    assert len(versions) == 2
    assert {(v["display_name"], v["status"]) for v in versions} == {("Dra. Renombrada", "inactive")}


def test_an_older_or_equal_version_never_changes_the_dimension(spark: SparkSession) -> None:
    """Preparation: after the change (source_version 2), the old record (version 1, first specialty)
    and the same version 2 arrive again. Expected: identical dimension. Requirement: CA5 (an old
    version never reverts), CA3 (repetition is stable)."""
    changed = _after_specialty_change(spark)

    for stale_version, specialty_id in ((1, SPECIALTY), (2, SPECIALTY)):
        again = _build(spark, changed, [professional(version=stale_version, specialty_id=specialty_id,
                                                     replicated_at="2026-11-20T00:00:00+00:00")])
        assert _versions(again) == _versions(changed)


def test_changing_back_is_a_real_new_version(spark: SparkSession) -> None:
    """Preparation: specialty 1 → 2 → 1. Expected: three contiguous versions."""
    back = _build(spark, _after_specialty_change(spark),
                  [professional(version=3, specialty_id=SPECIALTY, replicated_at="2026-12-01T00:00:00+00:00")])

    assert [(v["specialty_id"], v["is_current"]) for v in _versions(back)] == [
        (SPECIALTY, False), (SPECIALTY_2, False), (SPECIALTY, True)]
    assert dimension_violations({DIM_PROFESSIONAL: back}) == []


def test_each_batch_of_a_run_is_one_observation(spark: SparkSession) -> None:
    """Preparation: one run with two batches; the professional changes specialty between them.
    Expected: the same two versions as two separate runs."""
    in_one_run = _build(spark, empty(spark, DIM_PROFESSIONAL), [
        professional(batch_id=BATCH_1, version=1),
        professional(batch_id=BATCH_2, version=2, specialty_id=SPECIALTY_2, replicated_at="2026-11-01T12:00:00+00:00"),
    ], batch_ids=(BATCH_1, BATCH_2))

    assert _versions(in_one_run) == _versions(_after_specialty_change(spark))


def test_rebuilding_from_the_same_inputs_keeps_keys_and_history(spark: SparkSession) -> None:
    """Preparation: the dimension after a change is rebuilt again with the same staged rows of every
    batch. Expected: exactly the same rows (keys, intervals, flags). Requirement: E2-8 (small
    dimensions may be rebuilt keeping their keys and SCD history), section 5, R7."""
    changed = _after_specialty_change(spark)

    rebuilt = _build(spark, changed, [
        professional(batch_id=BATCH_1, version=1),
        professional(batch_id=BATCH_2, version=2, specialty_id=SPECIALTY_2, replicated_at="2026-11-01T12:00:00+00:00"),
    ], batch_ids=(BATCH_1, BATCH_2))

    assert _all_rows(rebuilt) == _all_rows(changed)


def test_inferred_member_keeps_its_key_when_completed(spark: SparkSession) -> None:
    """Preparation: an appointment references a professional not extracted yet; later the real
    record arrives. Expected: first an inferred current version ("Pendiente") with the definitive
    key; then the same single version with real attributes and is_inferred false (inferred member)."""
    inferred = _build(spark, empty(spark, DIM_PROFESSIONAL), [], referenced=[(CLINIC_CR, PROFESSIONAL_2)])
    (pending,) = _versions(inferred, PROFESSIONAL_2)
    assert (pending["display_name"], pending["specialty_name"], pending["is_inferred"]) == \
        (PENDING_LABEL, PENDING_LABEL, True)
    assert pending["professional_key"] == _key(spark, ORIGIN, PROFESSIONAL_2)

    completed = _build(spark, inferred, [professional(professional_id=PROFESSIONAL_2, version=1,
                                                      specialty_id=SPECIALTY_2, display_name="Dr. Real")])

    (real,) = _versions(completed, PROFESSIONAL_2)
    assert real["professional_key"] == pending["professional_key"]
    assert (real["display_name"], real["specialty_name"], real["is_inferred"], real["valid_from"]) == \
        ("Dr. Real", "Pediatría", False, ORIGIN)
    assert dimension_violations({DIM_PROFESSIONAL: completed}) == []


def test_referenced_professional_already_present_is_not_inferred(spark: SparkSession) -> None:
    dimension = _build(spark, empty(spark, DIM_PROFESSIONAL), [professional()],
                       referenced=[(CLINIC_CR, PROFESSIONAL)])

    assert len(_versions(dimension)) == 1
    assert dimension.where(F.col("is_inferred")).count() == 0


def test_validity_bounds_survive_a_parquet_round_trip(spark: SparkSession, tmp_path: Path) -> None:
    """0001-01-01 and 9999-12-31 are written and read back unchanged (Parquet rebase mode CORRECTED
    of the session factory)."""
    path = str(tmp_path / "dim_professional")
    _first_version(spark).write.parquet(path)

    row = spark.read.schema(DIM_PROFESSIONAL_SCHEMA).parquet(path).where(F.col("professional_key") != UNKNOWN_KEY) \
        .select(F.col("valid_from_utc").cast("string"), F.col("valid_to_utc").cast("string")).first()
    assert tuple(row) == (ORIGIN, OPEN)
