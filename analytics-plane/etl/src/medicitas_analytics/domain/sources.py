"""Extraction sources and their record contract (contract C4, decisions D02.2 and D09.1).

Each source declares the exact record fields written to the raw zone and the origin column each
one comes from. Only identifiers are renamed (``id`` → ``appointment_id``, ...); values are never
transformed by the extractor (D02.3).
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Origin(str, Enum):
    """OLTP database a source is read from."""

    SCHEDULER = "scheduler"
    CATALOG = "catalog"


class Source(str, Enum):
    APPOINTMENTS = "appointments"
    CLINICS = "clinics"
    PROFESSIONALS = "professionals"
    SERVICES = "services"
    SPECIALTIES = "specialties"


@dataclass(frozen=True)
class Field:
    """A record field and the origin column it is read from."""

    name: str
    column: str


@dataclass(frozen=True)
class SourceSpec:
    source: Source
    origin: Origin
    schema: str
    table: str
    fields: tuple[Field, ...]
    # Column holding the change mark for incremental reads (D01.2); None = full read every batch.
    change_column: str | None = None

    @property
    def field_names(self) -> tuple[str, ...]:
        return tuple(field.name for field in self.fields)


def _same(*names: str) -> tuple[Field, ...]:
    return tuple(Field(name, name) for name in names)


APPOINTMENTS = SourceSpec(
    source=Source.APPOINTMENTS,
    origin=Origin.SCHEDULER,
    schema="scheduling",
    table="appointments",
    fields=(
        Field("appointment_id", "id"),
        *_same(
            "tenant_id", "professional_id", "service_id", "starts_at", "ends_at", "status",
            "rescheduled_from_id", "created_at", "updated_at", "cancelled_at", "outcome_recorded_at",
            "version", "change_xid",
        ),
    ),
    change_column="change_xid",
)

CLINICS = SourceSpec(
    source=Source.CLINICS,
    origin=Origin.SCHEDULER,
    schema="scheduling",
    table="tenants",
    fields=(Field("tenant_id", "id"), *_same("slug", "name", "timezone", "version", "replicated_at")),
)

PROFESSIONALS = SourceSpec(
    source=Source.PROFESSIONALS,
    origin=Origin.SCHEDULER,
    schema="scheduling",
    table="catalog_professionals",
    fields=(
        Field("professional_id", "id"),
        *_same("tenant_id", "display_name", "specialty_id", "status", "version", "replicated_at"),
    ),
)

SERVICES = SourceSpec(
    source=Source.SERVICES,
    origin=Origin.SCHEDULER,
    schema="scheduling",
    table="catalog_services",
    fields=(
        Field("service_id", "id"),
        *_same("tenant_id", "specialty_id", "name", "duration_minutes", "status", "version", "replicated_at"),
    ),
)

SPECIALTIES = SourceSpec(
    source=Source.SPECIALTIES,
    origin=Origin.CATALOG,
    schema="catalog",
    table="specialties",
    fields=(Field("specialty_id", "id"), *_same("tenant_id", "name")),
)

# Scheduler sources are read in ONE snapshot (facts and their dimensions, D02.2).
SCHEDULER_SOURCES: tuple[SourceSpec, ...] = (APPOINTMENTS, CLINICS, PROFESSIONALS, SERVICES)
CATALOG_SOURCES: tuple[SourceSpec, ...] = (SPECIALTIES,)
ALL_SOURCES: tuple[SourceSpec, ...] = SCHEDULER_SOURCES + CATALOG_SOURCES

# Never allowed in any batch (C4, D09.1). "*_by_subject" columns are matched by suffix.
FORBIDDEN_FIELDS = frozenset(
    {"patient_id", "cancel_reason", "saga_id", "keycloak_subject", "user_id", "license_number"}
)
FORBIDDEN_FIELD_SUFFIX = "_by_subject"


def is_forbidden_field(name: str) -> bool:
    return name in FORBIDDEN_FIELDS or name.endswith(FORBIDDEN_FIELD_SUFFIX)
