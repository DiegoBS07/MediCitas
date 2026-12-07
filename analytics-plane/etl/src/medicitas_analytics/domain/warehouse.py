"""Dimensional model of the warehouse (contracts C6 and C7; decisions D04.1–D04.8).

Explicit schemas of the dimensions, the fact and the published meta tables (``sql/ddl/20_dw.sql``
and ``21_meta.sql`` declare the same columns; a unit test keeps them identical), the special
members and the static content of ``dim_date`` and ``dim_appointment_status``.

Special members (D04.8): ``-1`` = not applicable (e.g. ``cancelled_date_key`` of an appointment that
was not cancelled), ``-2`` = unknown (a reference that cannot be resolved). Inferred members are
regular rows (``is_inferred = true``) whose key is already the definitive hash key.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from medicitas_analytics.domain.appointments import AppointmentStatus

DIM_DATE = "dim_date"
DIM_CLINIC = "dim_clinic"
DIM_SERVICE = "dim_service"
DIM_PROFESSIONAL = "dim_professional"
DIM_APPOINTMENT_STATUS = "dim_appointment_status"
FACT_APPOINTMENT = "fact_appointment"

LOAD_STATUS = "load_status"
PIPELINE_RUNS = "pipeline_runs"
GATE_TABLE = "publication_gate"
GATE_OPEN = "OPEN"
GATE_LOCKED = "LOCKED"

# Rebuilt in every publication (small, D04.2) / generated once and then left as published (step 6.1).
REBUILT_DIMENSIONS: tuple[str, ...] = (DIM_CLINIC, DIM_SERVICE, DIM_PROFESSIONAL)
STATIC_DIMENSIONS: tuple[str, ...] = (DIM_DATE, DIM_APPOINTMENT_STATUS)

FACT_PARTITION_COLUMN = "scheduled_month"

NOT_APPLICABLE_KEY = -1
UNKNOWN_KEY = -2
SPECIAL_KEYS: tuple[int, ...] = (NOT_APPLICABLE_KEY, UNKNOWN_KEY)

# Attribute values of inferred (D04.8) and unknown members.
PENDING_LABEL = "Pendiente"
UNKNOWN_LABEL = "Desconocido"

# SCD2 validity bounds (D04.6): a first version covers all the history before it was observed; the
# current version is open. Intervals are [valid_from_utc, valid_to_utc). Written as UTC text and cast
# by Spark (session time zone UTC): a Python datetime literal of year 1 would cross the JVM through
# java.sql.Timestamp, whose hybrid Julian calendar shifts dates before 1582.
VALID_FROM_ORIGIN = "0001-01-01 00:00:00"
VALID_TO_OPEN = "9999-12-31 00:00:00"
# Version of an inferred professional: any real source version (>= 1, rule R07) supersedes it.
INFERRED_SOURCE_VERSION = 0


def valid_from_origin() -> Column:
    return F.lit(VALID_FROM_ORIGIN).cast(TimestampType())


def valid_to_open() -> Column:
    return F.lit(VALID_TO_OPEN).cast(TimestampType())

# -- dim_date (C7) ------------------------------------------------------------------------------
DATE_RANGE_START = date(2020, 1, 1)
DATE_RANGE_END = date(2035, 12, 31)
DATE_KEY_MIN = 20200101
DATE_KEY_MAX = 20351231
MONTH_NAMES_ES: tuple[str, ...] = ("Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto",
                                   "Septiembre", "Octubre", "Noviembre", "Diciembre")
DAY_NAMES_ES: tuple[str, ...] = ("Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo")  # ISO 1..7
DATE_SPECIAL_LABELS: dict[int, str] = {NOT_APPLICABLE_KEY: "No aplica", UNKNOWN_KEY: "Desconocida"}

# -- dim_appointment_status (C7): code, Spanish label, order, in b's / in c's denominator ----------
APPOINTMENT_STATUS_ROWS: tuple[tuple[str, str, int, bool, bool], ...] = (
    (AppointmentStatus.BOOKED.value, "Reservada", 1, False, True),
    (AppointmentStatus.ATTENDED.value, "Atendida", 2, True, True),
    (AppointmentStatus.NO_SHOW.value, "Ausente", 3, True, True),
    (AppointmentStatus.CANCELLED.value, "Cancelada", 4, False, True),
    (AppointmentStatus.RESCHEDULED.value, "Reprogramada", 5, False, False),
)
# Fact flag of each in-scope status (D03.6): additive 0/1 measures of the indicators (section 6.8).
STATUS_FLAGS: dict[str, str] = {
    AppointmentStatus.BOOKED.value: "is_booked",
    AppointmentStatus.ATTENDED.value: "is_attended",
    AppointmentStatus.NO_SHOW.value: "is_no_show",
    AppointmentStatus.CANCELLED.value: "is_cancelled",
    AppointmentStatus.RESCHEDULED.value: "is_rescheduled",
}


def _schema(*fields: tuple[str, object]) -> StructType:
    # Catalog columns are nullable (Hive DDL has no NOT NULL): the ETL validates required values.
    return StructType([StructField(name, data_type, True) for name, data_type in fields])


_S, _I, _L, _B, _T = StringType(), IntegerType(), LongType(), BooleanType(), TimestampType()

DIM_DATE_SCHEMA = _schema(
    ("date_key", _I), ("date", DateType()), ("year", _I), ("quarter", _I), ("month", _I),
    ("month_name_es", _S), ("year_month", _S), ("day", _I), ("day_of_week", _I), ("day_name_es", _S),
    ("is_weekend", _B),
)
DIM_CLINIC_SCHEMA = _schema(
    ("clinic_key", _L), ("tenant_id", _S), ("slug", _S), ("clinic_name", _S), ("timezone", _S),
    ("is_inferred", _B),
)
DIM_SERVICE_SCHEMA = _schema(
    ("service_key", _L), ("tenant_id", _S), ("service_id", _S), ("service_name", _S), ("duration_minutes", _I),
    ("specialty_id", _S), ("specialty_name", _S), ("status", _S), ("is_inferred", _B),
)
DIM_PROFESSIONAL_SCHEMA = _schema(
    ("professional_key", _L), ("tenant_id", _S), ("professional_id", _S), ("display_name", _S),
    ("specialty_id", _S), ("specialty_name", _S), ("status", _S), ("valid_from_utc", _T), ("valid_to_utc", _T),
    ("is_current", _B), ("source_version", _L), ("attr_hash", _L), ("is_inferred", _B),
)
DIM_APPOINTMENT_STATUS_SCHEMA = _schema(
    ("status_code", _S), ("status_label_es", _S), ("status_order", _I), ("in_no_show_denominator", _B),
    ("in_cancellation_denominator", _B),
)
# Without the partition column: the data files of a partition never contain it.
FACT_DATA_SCHEMA = _schema(
    ("appointment_key", _L), ("tenant_id", _S), ("appointment_id", _S), ("clinic_key", _L), ("service_key", _L),
    ("professional_key", _L), ("created_date_key", _I), ("scheduled_date_key", _I), ("cancelled_date_key", _I),
    ("outcome_date_key", _I), ("status_code", _S), ("created_at_utc", _T), ("scheduled_start_utc", _T),
    ("scheduled_end_utc", _T), ("scheduled_start_local", _T), ("cancelled_at_utc", _T),
    ("outcome_recorded_at_utc", _T), ("rescheduled_from_appointment_id", _S), ("rescheduled_to_appointment_id", _S),
    ("lead_time_hours", DoubleType()), ("duration_minutes", _I), ("is_booked", _I), ("is_attended", _I),
    ("is_no_show", _I), ("is_cancelled", _I), ("is_rescheduled", _I), ("applied_version", _L),
    ("source_batch_id", _S), ("published_at_utc", _T),
)
FACT_SCHEMA = StructType([*FACT_DATA_SCHEMA.fields, StructField(FACT_PARTITION_COLUMN, _S, True)])

LOAD_STATUS_SCHEMA = _schema(
    ("tenant_id", _S), ("clinic_name", _S), ("publication_id", _S), ("completed_at_utc", _T),
    ("batch_ids", ArrayType(_S, True)),
)
PIPELINE_RUNS_SCHEMA = _schema(
    ("run_id", _S), ("publication_id", _S), ("tenant_id", _S), ("rows_read", _L), ("rows_valid", _L),
    ("rows_rejected", _L), ("rows_applied", _L), ("status", _S), ("finished_at_utc", _T),
)

WAREHOUSE_SCHEMAS: dict[str, StructType] = {
    DIM_DATE: DIM_DATE_SCHEMA,
    DIM_CLINIC: DIM_CLINIC_SCHEMA,
    DIM_SERVICE: DIM_SERVICE_SCHEMA,
    DIM_PROFESSIONAL: DIM_PROFESSIONAL_SCHEMA,
    DIM_APPOINTMENT_STATUS: DIM_APPOINTMENT_STATUS_SCHEMA,
    FACT_APPOINTMENT: FACT_SCHEMA,
}
META_SCHEMAS: dict[str, StructType] = {LOAD_STATUS: LOAD_STATUS_SCHEMA, PIPELINE_RUNS: PIPELINE_RUNS_SCHEMA}

# Surrogate key column of each dimension (unique per table, step 6.3).
DIMENSION_KEYS: dict[str, str] = {
    DIM_DATE: "date_key",
    DIM_CLINIC: "clinic_key",
    DIM_SERVICE: "service_key",
    DIM_PROFESSIONAL: "professional_key",
    DIM_APPOINTMENT_STATUS: "status_code",
}
# Business key each hash key is computed from (collision check, step 6.3).
DIMENSION_BUSINESS_KEYS: dict[str, tuple[str, ...]] = {
    DIM_CLINIC: ("tenant_id",),
    DIM_SERVICE: ("tenant_id", "service_id"),
    DIM_PROFESSIONAL: ("tenant_id", "professional_id", "valid_from_utc"),
}
