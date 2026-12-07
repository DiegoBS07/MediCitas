"""Synthetic raw records for the staging unit tests (no real data; contract C4 field sets)."""

from __future__ import annotations

from typing import Any

CLINIC_CR = "10000000-0000-4000-8000-000000000001"     # America/Costa_Rica (UTC-6, no DST)
CLINIC_PA = "10000000-0000-4000-8000-000000000002"     # America/Panama (UTC-5)
CLINIC_UNKNOWN = "10000000-0000-4000-8000-0000000000ff"
PROFESSIONAL = "42000000-0000-4000-8000-000000000001"
SERVICE = "41000000-0000-4000-8000-000000000001"
SPECIALTY = "40000000-0000-4000-8000-000000000001"


def appointment_id(n: int) -> str:
    return f"30000000-0000-4000-8000-{n:012d}"


def appointment(n: int = 1, **overrides: Any) -> dict[str, Any]:
    """A valid ``booked`` appointment of the Costa Rica clinic; ``overrides`` replace fields."""
    record = {
        "appointment_id": appointment_id(n),
        "tenant_id": CLINIC_CR,
        "professional_id": PROFESSIONAL,
        "service_id": SERVICE,
        "starts_at": "2026-10-21T14:45:00+00:00",
        "ends_at": "2026-10-21T15:00:00+00:00",
        "status": "booked",
        "rescheduled_from_id": None,
        "created_at": "2026-10-18T14:45:00+00:00",
        "updated_at": "2026-10-18T14:45:00.123456+00:00",
        "cancelled_at": None,
        "outcome_recorded_at": None,
        "version": 1,
        "change_xid": "2876",
    }
    record.update(overrides)
    return record


def clinic(tenant_id: str = CLINIC_CR, timezone: str | None = "America/Costa_Rica", version: Any = 1,
           **overrides: Any) -> dict[str, Any]:
    record = {"tenant_id": tenant_id, "slug": f"clinic-{tenant_id[-2:]}", "name": "Clínica de prueba",
              "timezone": timezone, "version": version, "replicated_at": "2026-12-01T10:00:00+00:00"}
    record.update(overrides)
    return record


def professional(version: Any = 1, **overrides: Any) -> dict[str, Any]:
    record = {"professional_id": PROFESSIONAL, "tenant_id": CLINIC_CR, "display_name": "Dra. Prueba",
              "specialty_id": SPECIALTY, "status": "active", "version": version,
              "replicated_at": "2026-12-01T10:00:00+00:00"}
    record.update(overrides)
    return record


def service(**overrides: Any) -> dict[str, Any]:
    record = {"service_id": SERVICE, "tenant_id": CLINIC_CR, "specialty_id": SPECIALTY, "name": "Consulta",
              "duration_minutes": 30, "status": "active", "version": 1, "replicated_at": "2026-12-01T10:00:00+00:00"}
    record.update(overrides)
    return record


def specialty(**overrides: Any) -> dict[str, Any]:
    record = {"specialty_id": SPECIALTY, "tenant_id": CLINIC_CR, "name": "Medicina general"}
    record.update(overrides)
    return record
