"""SCD1 dimensions, static dimensions, surrogate keys and dimension validation (steps 6.1–6.3;
decisions D04.2, D04.3, D04.8; E2-7, E2-8)."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.scd1 import build_dim_clinic, build_dim_service
from medicitas_analytics.application.dimensions.specialties import specialty_names
from medicitas_analytics.application.dimensions.static import build_dim_appointment_status, build_dim_date
from medicitas_analytics.application.dimensions.validation import (
    DimensionValidationError,
    dimension_violations,
    validate_dimensions,
)
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.surrogate_keys import clinic_key, professional_key, service_key, specialty_hash
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    PENDING_LABEL,
    UNKNOWN_KEY,
    UNKNOWN_LABEL,
)
from warehouse_samples import (
    BATCH_1,
    BATCH_2,
    CLINIC_CR,
    CLINIC_PA,
    SERVICE,
    SERVICE_2,
    SPECIALTY_2,
    clinic,
    empty,
    service,
    specialty,
    staged,
)

pytestmark = pytest.mark.e2("E2-7")


def _scalar(spark: SparkSession, column) -> Any:  # noqa: ANN001 - a Spark Column
    return spark.range(1).select(column).first()[0]


# -- surrogate keys (D04.3) ---------------------------------------------------------------------------
def test_surrogate_keys_are_deterministic_and_typed(spark: SparkSession) -> None:
    """The same business key always gives the same key; the type prefix keeps a clinic and a service
    with the same UUID apart; each SCD2 version has its own key."""
    tenant = F.lit(CLINIC_CR)
    assert _scalar(spark, clinic_key(tenant)) == _scalar(spark, clinic_key(tenant))
    assert _scalar(spark, clinic_key(tenant)) != _scalar(spark, service_key(tenant, F.lit(None).cast("string")))
    assert _scalar(spark, service_key(tenant, F.lit(SERVICE))) != _scalar(spark, service_key(tenant, F.lit(SERVICE_2)))
    first = professional_key(tenant, F.lit("p"), F.lit("2026-01-01 00:00:00").cast("timestamp"))
    second = professional_key(tenant, F.lit("p"), F.lit("2026-02-01 00:00:00").cast("timestamp"))
    assert _scalar(spark, first) != _scalar(spark, second)
    assert _scalar(spark, specialty_hash(F.lit(None).cast("string"))) is not None


# -- static dimensions --------------------------------------------------------------------------------
def test_dim_date_covers_the_range_with_spanish_labels(spark: SparkSession) -> None:
    """2020-01-01..2035-12-31 (5844 days) plus -1 and -2; ISO day of week, weekend and Spanish
    names. Requirement: C7, D04.2 (date with roles)."""
    dates = build_dim_date(spark)

    assert dates.count() == 5844 + 2
    assert dates.select("date_key").distinct().count() == 5846
    sunday = dates.where(F.col("date_key") == 20261206).first().asDict()
    assert {k: sunday[k] for k in ("year", "quarter", "month", "month_name_es", "year_month", "day", "day_of_week",
                                   "day_name_es", "is_weekend")} == {
        "year": 2026, "quarter": 4, "month": 12, "month_name_es": "Diciembre", "year_month": "2026-12", "day": 6,
        "day_of_week": 7, "day_name_es": "Domingo", "is_weekend": True}
    monday = dates.where(F.col("date_key") == 20261207).first()
    assert (monday["day_of_week"], monday["day_name_es"], monday["is_weekend"]) == (1, "Lunes", False)
    assert dates.where(F.col("date_key") == 20240229).count() == 1
    special = {row["date_key"]: row["month_name_es"] for row in dates.where(F.col("date_key") < 0).collect()}
    assert special == {-1: "No aplica", -2: "Desconocida"}
    assert dimension_violations({DIM_DATE: dates}) == []


def test_dim_appointment_status_has_the_five_in_scope_states(spark: SparkSession) -> None:
    rows = {row["status_code"]: tuple(row)[1:] for row in build_dim_appointment_status(spark).collect()}

    assert rows == {
        "booked": ("Reservada", 1, False, True), "attended": ("Atendida", 2, True, True),
        "no_show": ("Ausente", 3, True, True), "cancelled": ("Cancelada", 4, False, True),
        "rescheduled": ("Reprogramada", 5, False, False),
    }


# -- SCD1 (D04.2, D04.8) ------------------------------------------------------------------------------
def _clinics(spark: SparkSession, published: DataFrame, rows: list[dict], batch_ids=(BATCH_1,),
             referenced: list[str] = ()) -> DataFrame:
    references = spark.createDataFrame([(tenant,) for tenant in referenced], "tenant_id string")
    return build_dim_clinic(spark, published, staged(spark, Source.CLINICS, rows), list(batch_ids), references)


def _by_tenant(dimension: DataFrame) -> dict[str, dict[str, Any]]:
    return {row["tenant_id"]: row.asDict() for row in dimension.where(F.col("clinic_key") != UNKNOWN_KEY).collect()}


def test_dim_clinic_overwrites_attributes_and_keeps_keys(spark: SparkSession) -> None:
    """Preparation: a published clinic renamed in a later run; the latest batch of a run wins.
    Expected: one row per clinic, new name, same key; unknown member present. Requirement: SCD1,
    stable keys when rebuilt (E2-8)."""
    first = _clinics(spark, empty(spark, DIM_CLINIC), [clinic(), clinic(tenant_id=CLINIC_PA)]).persist()
    renamed = _clinics(spark, first, [clinic(name="Viejo nombre", version=2),
                                      clinic(batch_id=BATCH_2, name="Nuevo nombre", version=3)],
                       batch_ids=(BATCH_1, BATCH_2))

    before, after = _by_tenant(first), _by_tenant(renamed)
    assert after[CLINIC_CR]["clinic_name"] == "Nuevo nombre"
    assert after[CLINIC_CR]["clinic_key"] == before[CLINIC_CR]["clinic_key"]
    assert after[CLINIC_PA] == before[CLINIC_PA]
    unknown = renamed.where(F.col("clinic_key") == UNKNOWN_KEY).first()
    assert (unknown["clinic_name"], unknown["tenant_id"]) == (UNKNOWN_LABEL, None)
    assert dimension_violations({DIM_CLINIC: renamed}) == []


def test_dim_clinic_infers_a_referenced_clinic_and_completes_it_with_the_same_key(spark: SparkSession) -> None:
    inferred = _clinics(spark, empty(spark, DIM_CLINIC), [], referenced=[CLINIC_PA]).persist()
    pending = _by_tenant(inferred)[CLINIC_PA]
    assert (pending["clinic_name"], pending["is_inferred"], pending["timezone"]) == (PENDING_LABEL, True, None)

    completed = _by_tenant(_clinics(spark, inferred, [clinic(tenant_id=CLINIC_PA)]))[CLINIC_PA]
    assert completed["clinic_key"] == pending["clinic_key"]
    assert (completed["is_inferred"], completed["timezone"]) == (False, "America/Panama")


def _services(spark: SparkSession, published: DataFrame, rows: list[dict], specialties: list[dict],
              referenced: list[tuple[str, str]] = (), batch_ids=(BATCH_1,)) -> DataFrame:
    names = specialty_names(staged(spark, Source.SPECIALTIES, specialties), list(batch_ids), published)
    references = spark.createDataFrame(list(referenced), "tenant_id string, service_id string")
    return build_dim_service(spark, published, staged(spark, Source.SERVICES, rows), list(batch_ids), references,
                             names)


def _by_service(dimension: DataFrame) -> dict[str, dict[str, Any]]:
    return {row["service_id"]: row.asDict() for row in dimension.where(F.col("service_key") != UNKNOWN_KEY).collect()}


def test_dim_service_denormalizes_the_specialty_name(spark: SparkSession) -> None:
    """Preparation: two services; one specialty is in the batch's catalog, the other is not known
    anywhere. Expected: the catalog name, "Pendiente" for the unknown one. Then a batch without
    specialties keeps the published names. Requirement: D04.2, D04.8."""
    first = _services(spark, empty(spark, DIM_SERVICE),
                      [service(), service(service_id=SERVICE_2, specialty_id=SPECIALTY_2, name="Vacunas")],
                      [specialty()]).persist()
    assert {k: v["specialty_name"] for k, v in _by_service(first).items()} == {
        SERVICE: "Medicina general", SERVICE_2: PENDING_LABEL}

    later = _services(spark, first, [service(version=2, name="Consulta general")], [])
    services = _by_service(later)
    assert services[SERVICE]["specialty_name"] == "Medicina general"
    assert services[SERVICE]["service_name"] == "Consulta general"
    assert services[SERVICE]["service_key"] == _by_service(first)[SERVICE]["service_key"]


def test_dim_service_infers_a_referenced_service(spark: SparkSession) -> None:
    inferred = _services(spark, empty(spark, DIM_SERVICE), [], [], referenced=[(CLINIC_CR, SERVICE_2)])

    row = _by_service(inferred)[SERVICE_2]
    assert (row["service_name"], row["specialty_name"], row["is_inferred"]) == (PENDING_LABEL, PENDING_LABEL, True)
    assert row["service_key"] == _scalar(spark, service_key(F.lit(CLINIC_CR), F.lit(SERVICE_2)))
    assert dimension_violations({DIM_SERVICE: inferred}) == []


# -- validation (step 6.3) ----------------------------------------------------------------------------
def _professional_versions(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    """(key, professional_id, valid_from, valid_to, is_current) rows of dim_professional."""
    frame = spark.createDataFrame(rows, "professional_key bigint, professional_id string, valid_from string, "
                                        "valid_to string, is_current boolean")
    return frame.select(
        "professional_key", F.lit(CLINIC_CR).alias("tenant_id"), "professional_id",
        F.col("valid_from").cast("timestamp").alias("valid_from_utc"),
        F.col("valid_to").cast("timestamp").alias("valid_to_utc"), "is_current")


ORIGIN, OPEN = "0001-01-01 00:00:00", "9999-12-31 00:00:00"


@pytest.mark.scd2
@pytest.mark.parametrize("rows, check", [
    ([(1, "a", ORIGIN, "2026-01-01 00:00:00", True), (2, "a", "2026-01-01 00:00:00", OPEN, True)],
     "not exactly one current version"),
    ([(1, "a", ORIGIN, "2026-02-01 00:00:00", False), (2, "a", "2026-01-01 00:00:00", OPEN, True)],
     "intervals overlap or leave a gap"),
    ([(1, "a", ORIGIN, "2026-01-01 00:00:00", False), (2, "a", "2026-02-01 00:00:00", OPEN, True)],
     "intervals overlap or leave a gap"),
    ([(1, "a", "2020-01-01 00:00:00", OPEN, True)], "first version does not start at 0001-01-01"),
    ([(1, "a", ORIGIN, "2026-01-01 00:00:00", True)], "last version is not the open current one"),
    ([(1, "a", "2026-01-01 00:00:00", "2026-01-01 00:00:00", True)], "empty or undefined validity interval"),
    ([(1, "a", ORIGIN, OPEN, True), (1, "b", ORIGIN, OPEN, True)], "professional_key is not unique"),
])
def test_validation_detects_broken_scd2_histories(spark: SparkSession, rows: list[tuple], check: str) -> None:
    """Each broken history is reported with the check it fails; nothing is published."""
    violations = dimension_violations({DIM_PROFESSIONAL: _professional_versions(spark, rows)})

    assert check in {violation.check for violation in violations}
    with pytest.raises(DimensionValidationError, match=check.split(" (")[0]):
        validate_dimensions({DIM_PROFESSIONAL: _professional_versions(spark, rows)})


@pytest.mark.scd2
def test_validation_accepts_a_contiguous_history(spark: SparkSession) -> None:
    rows = [(1, "a", ORIGIN, "2026-01-01 00:00:00", False), (2, "a", "2026-01-01 00:00:00", OPEN, True),
            (3, "b", ORIGIN, OPEN, True), (UNKNOWN_KEY, None, None, None, True)]

    assert dimension_violations({DIM_PROFESSIONAL: _professional_versions(spark, rows)}) == []


def test_validation_detects_a_hash_collision(spark: SparkSession) -> None:
    """Two business keys with the same surrogate key abort the publication (D04.3)."""
    collided = spark.createDataFrame([(7, CLINIC_CR, "x"), (7, CLINIC_CR, "y")],
                                     "service_key bigint, tenant_id string, service_id string")

    checks = {violation.check for violation in dimension_violations({DIM_SERVICE: collided})}
    assert "hash collision (one key, several business keys)" in checks


def test_status_dimension_passes_validation(spark: SparkSession) -> None:
    assert dimension_violations({DIM_APPOINTMENT_STATUS: build_dim_appointment_status(spark)}) == []
