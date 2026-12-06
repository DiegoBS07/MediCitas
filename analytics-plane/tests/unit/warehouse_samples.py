"""Synthetic staged rows and published tables for the Etapa 6 unit tests (no real data).

Staged rows have the typed ``stg_*`` columns of ``domain/schemas.py`` plus ``batch_id``. The local
columns of an appointment are derived with the same column functions the staging uses (D03.5), so
the tests state instants in UTC and the clinic zone, as the OLTP would.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from medicitas_analytics.application.frames import conform
from medicitas_analytics.domain.normalization import local_date_key, local_month, local_timestamp
from medicitas_analytics.domain.schemas import STAGING_SCHEMAS
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import META_SCHEMAS, WAREHOUSE_SCHEMAS
from staging_samples import CLINIC_CR, CLINIC_PA, PROFESSIONAL, SERVICE, SPECIALTY, appointment_id

SPECIALTY_2 = "40000000-0000-4000-8000-000000000002"
PROFESSIONAL_2 = "42000000-0000-4000-8000-000000000002"
SERVICE_2 = "41000000-0000-4000-8000-000000000002"
ZONES = {CLINIC_CR: "America/Costa_Rica", CLINIC_PA: "America/Panama"}

BATCH_1 = "incremental-20261201T100000Z-100"
BATCH_2 = "incremental-20261202T100000Z-200"
BATCH_3 = "incremental-20261203T100000Z-300"


def utc(text: str) -> datetime:
    """An aware UTC instant from ISO-8601 text."""
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def _with_batch(schema: StructType) -> StructType:
    return StructType([*schema.fields, StructField("batch_id", StringType(), True)])


def staged(spark: SparkSession, source: Source, rows: Sequence[Mapping[str, Any]]) -> DataFrame:
    """``stg_<source>`` rows (with ``batch_id``); missing columns are NULL."""
    schema = _with_batch(STAGING_SCHEMAS[source])
    return spark.createDataFrame([tuple(row.get(name) for name in schema.fieldNames()) for row in rows], schema)


def empty(spark: SparkSession, table: str) -> DataFrame:
    return spark.createDataFrame([], {**WAREHOUSE_SCHEMAS, **META_SCHEMAS}[table])


def appointment(n: int = 1, *, batch_id: str = BATCH_1, version: int = 1, status: str = "booked",
                tenant_id: str = CLINIC_CR, professional_id: str = PROFESSIONAL, service_id: str = SERVICE,
                starts: str = "2026-10-21T14:45:00+00:00", minutes: int = 15,
                created: str = "2026-10-18T14:45:00+00:00", rescheduled_from: int | None = None,
                cancelled_at: str | None = None, outcome_at: str | None = None) -> dict[str, Any]:
    """A staged appointment (UTC instants as text, converted by ``staged_appointments``)."""
    start = utc(starts)
    return {
        "appointment_id": appointment_id(n), "tenant_id": tenant_id, "professional_id": professional_id,
        "service_id": service_id, "starts_at_utc": start,
        "ends_at_utc": datetime.fromtimestamp(start.timestamp() + minutes * 60, timezone.utc),
        "status": status, "rescheduled_from_id": None if rescheduled_from is None else appointment_id(rescheduled_from),
        "created_at_utc": utc(created), "updated_at_utc": utc(created),
        "cancelled_at_utc": None if cancelled_at is None else utc(cancelled_at),
        "outcome_recorded_at_utc": None if outcome_at is None else utc(outcome_at),
        "version": version, "change_xid": 1000 + version, "clinic_timezone": ZONES[tenant_id], "batch_id": batch_id,
    }


def staged_appointments(spark: SparkSession, rows: Sequence[Mapping[str, Any]]) -> DataFrame:
    """``stg_appointments`` rows: local columns derived from the clinic zone, as in step 5.3."""
    base = staged(spark, Source.APPOINTMENTS, rows)
    zone = F.col("clinic_timezone")
    derived = base.withColumns({
        "scheduled_start_local": local_timestamp(F.col("starts_at_utc"), zone),
        "scheduled_date_key": local_date_key(F.col("starts_at_utc"), zone),
        "scheduled_month": local_month(F.col("starts_at_utc"), zone),
        "created_date_key": local_date_key(F.col("created_at_utc"), zone),
        "cancelled_date_key": local_date_key(F.col("cancelled_at_utc"), zone),
        "outcome_date_key": local_date_key(F.col("outcome_recorded_at_utc"), zone),
    })
    return conform(derived, _with_batch(STAGING_SCHEMAS[Source.APPOINTMENTS]))


def professional(*, batch_id: str = BATCH_1, version: int = 1, specialty_id: str | None = SPECIALTY,
                 replicated_at: str = "2026-10-01T00:00:00+00:00", display_name: str = "Dra. Prueba",
                 status: str = "active", professional_id: str = PROFESSIONAL,
                 tenant_id: str = CLINIC_CR) -> dict[str, Any]:
    return {"professional_id": professional_id, "tenant_id": tenant_id, "display_name": display_name,
            "specialty_id": specialty_id, "status": status, "version": version,
            "replicated_at_utc": utc(replicated_at), "batch_id": batch_id}


def clinic(*, batch_id: str = BATCH_1, tenant_id: str = CLINIC_CR, name: str = "Clínica Central",
           version: int = 1) -> dict[str, Any]:
    return {"tenant_id": tenant_id, "slug": f"clinica-{tenant_id[-1]}", "name": name, "timezone": ZONES[tenant_id],
            "version": version, "replicated_at_utc": utc("2026-10-01T00:00:00+00:00"), "batch_id": batch_id}


def service(*, batch_id: str = BATCH_1, service_id: str = SERVICE, specialty_id: str = SPECIALTY,
            name: str = "Consulta", version: int = 1, tenant_id: str = CLINIC_CR) -> dict[str, Any]:
    return {"service_id": service_id, "tenant_id": tenant_id, "specialty_id": specialty_id, "name": name,
            "duration_minutes": 30, "status": "active", "version": version,
            "replicated_at_utc": utc("2026-10-01T00:00:00+00:00"), "batch_id": batch_id}


def specialty(*, batch_id: str = BATCH_1, specialty_id: str = SPECIALTY, name: str = "Medicina general",
              tenant_id: str = CLINIC_CR) -> dict[str, Any]:
    return {"specialty_id": specialty_id, "tenant_id": tenant_id, "name": name, "batch_id": batch_id}
