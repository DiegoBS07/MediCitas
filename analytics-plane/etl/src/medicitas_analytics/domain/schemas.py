"""Explicit Spark schemas of the raw, staging and quarantine layers (step 5.1; decisions D03.1, D03.5).

- Raw: every C4 field is read as ``StringType`` plus ``_corrupt_record``, so a malformed value never
  makes Spark drop or silently null a record: typing happens afterwards, where a failed conversion
  becomes a quality rule with a reason (C9).
- Staging: typed columns. Instants are UTC ``TimestampType`` columns named ``<field>_utc``.
  ``stg_appointments`` adds the clinic time zone and the local dates derived from it (D03.5).
- Quarantine: contract C6.

``batch_id`` is the partition column of every staging table: it comes from the partition directory,
so it is not part of the data schemas below.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from pyspark.sql.types import (
    ArrayType,
    DataType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from medicitas_analytics.domain.sources import ALL_SOURCES, Source, SourceSpec

CORRUPT_RECORD_COLUMN = "_corrupt_record"
PARTITION_COLUMN = "batch_id"
# Working columns of a record being staged: the raw strings (struct) and the raw record as text,
# kept next to the typed columns so rules can tell "absent" from "unconvertible" and quarantine
# can keep the original record.
RAW_STRUCT_COLUMN = "_raw"
RAW_RECORD_COLUMN = "_raw_record"


class FieldKind(str, Enum):
    """Target type of a raw (string) field once staged."""

    TEXT = "text"
    BIGINT = "bigint"
    INTEGER = "integer"
    INSTANT = "instant"  # ISO-8601 with offset → UTC instant

    @property
    def spark_type(self) -> DataType:
        return _SPARK_TYPES[self]


_SPARK_TYPES: dict[FieldKind, DataType] = {
    FieldKind.TEXT: StringType(),
    FieldKind.BIGINT: LongType(),
    FieldKind.INTEGER: IntegerType(),
    FieldKind.INSTANT: TimestampType(),
}


@dataclass(frozen=True)
class TypedField:
    name: str
    kind: FieldKind = FieldKind.TEXT

    @property
    def staged_name(self) -> str:
        return f"{self.name}_utc" if self.kind is FieldKind.INSTANT else self.name


def _fields(*specs: str | tuple[str, FieldKind]) -> tuple[TypedField, ...]:
    return tuple(TypedField(spec) if isinstance(spec, str) else TypedField(*spec) for spec in specs)


_INSTANT, _BIGINT, _INTEGER = FieldKind.INSTANT, FieldKind.BIGINT, FieldKind.INTEGER

# Typed view of every C4 field, in the record order of domain.sources.
RECORD_FIELDS: dict[Source, tuple[TypedField, ...]] = {
    Source.APPOINTMENTS: _fields(
        "appointment_id", "tenant_id", "professional_id", "service_id",
        ("starts_at", _INSTANT), ("ends_at", _INSTANT), "status", "rescheduled_from_id",
        ("created_at", _INSTANT), ("updated_at", _INSTANT), ("cancelled_at", _INSTANT),
        ("outcome_recorded_at", _INSTANT), ("version", _BIGINT), ("change_xid", _BIGINT),
    ),
    Source.CLINICS: _fields("tenant_id", "slug", "name", "timezone", ("version", _BIGINT), ("replicated_at", _INSTANT)),
    Source.PROFESSIONALS: _fields(
        "professional_id", "tenant_id", "display_name", "specialty_id", "status",
        ("version", _BIGINT), ("replicated_at", _INSTANT),
    ),
    Source.SERVICES: _fields(
        "service_id", "tenant_id", "specialty_id", "name", ("duration_minutes", _INTEGER), "status",
        ("version", _BIGINT), ("replicated_at", _INSTANT),
    ),
    Source.SPECIALTIES: _fields("specialty_id", "tenant_id", "name"),
}


def raw_schema(spec: SourceSpec) -> StructType:
    """Every C4 field as a nullable string, plus the PERMISSIVE corrupt-record column."""
    return StructType(
        [StructField(name, StringType(), True) for name in spec.field_names]
        + [StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
    )


RAW_SCHEMAS: dict[Source, StructType] = {spec.source: raw_schema(spec) for spec in ALL_SOURCES}


def _typed_schema(source: Source) -> StructType:
    return StructType([StructField(field.staged_name, field.kind.spark_type, True) for field in RECORD_FIELDS[source]])


# Columns stg_appointments adds to the typed record (D03.5): the clinic's IANA zone and the local
# wall-clock start, date keys (yyyymmdd) and month (yyyy-MM, the fact partition of D04.4).
APPOINTMENT_LOCAL_FIELDS: tuple[StructField, ...] = (
    StructField("clinic_timezone", StringType(), True),
    StructField("scheduled_start_local", TimestampType(), True),
    StructField("scheduled_date_key", IntegerType(), True),
    StructField("scheduled_month", StringType(), True),
    StructField("created_date_key", IntegerType(), True),
    StructField("cancelled_date_key", IntegerType(), True),
    StructField("outcome_date_key", IntegerType(), True),
)

STAGING_SCHEMAS: dict[Source, StructType] = {
    source: _typed_schema(source) for source in RECORD_FIELDS
}
STAGING_SCHEMAS[Source.APPOINTMENTS] = StructType(
    list(STAGING_SCHEMAS[Source.APPOINTMENTS].fields) + list(APPOINTMENT_LOCAL_FIELDS)
)

STAGING_TABLES: dict[Source, str] = {source: f"stg_{source.value}" for source in Source}

QUARANTINE_TABLE = "quarantine_records"
# Catalog columns are nullable (Hive DDL has no NOT NULL); the staging code always fills source,
# rule_ids, reason_codes and quarantined_at_utc.
QUARANTINE_SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("record_key", StringType(), True),
    StructField("rule_ids", ArrayType(StringType(), True), True),
    StructField("reason_codes", ArrayType(StringType(), True), True),
    StructField("reason_detail", StringType(), True),
    StructField("raw_record", StringType(), True),
    StructField("quarantined_at_utc", TimestampType(), True),
])
