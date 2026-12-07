"""Reads of the published ``test`` warehouse used by the control-set acceptance tests, all through
the Spark Thrift Server (the endpoint Superset uses) and the exposed view."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from thrift_support import fetch_all, thrift_cursor

from medicitas_analytics.config import AnalyticsConfig

APPOINTMENT_PREFIX = "9d000000-0000-4000-8000-000000000"
# Business content of a fact: everything but publication bookkeeping (published_at_utc, source batch).
FACT_COLUMNS = (
    "appointment_id", "tenant_id", "status_code", "scheduled_date", "scheduled_month", "created_date",
    "cancelled_date_key", "outcome_date_key", "professional_id", "professional_specialty", "service_id",
    "scheduled_start_utc", "scheduled_end_utc", "scheduled_start_local", "cancelled_at_utc",
    "outcome_recorded_at_utc", "rescheduled_from_appointment_id", "rescheduled_to_appointment_id",
    "lead_time_hours", "duration_minutes", "is_booked", "is_attended", "is_no_show", "is_cancelled",
    "is_rescheduled", "applied_version",
)


def suffix(appointment_id: str | None) -> str | None:
    return None if appointment_id is None else appointment_id.removeprefix(APPOINTMENT_PREFIX)


def facts(config: AnalyticsConfig) -> dict[str, dict[str, Any]]:
    """Every fact of the control set, by appointment id suffix (``"101"``)."""
    database = config.space.warehouse_database
    with thrift_cursor() as cursor:
        cursor.execute(f"SELECT {', '.join(FACT_COLUMNS)} FROM {database}.v_appointment_analytics "
                       f"WHERE appointment_id LIKE '{APPOINTMENT_PREFIX}%' ORDER BY appointment_id")
        names = [column[0].split(".")[-1] for column in cursor.description]
        rows = cursor.fetchall()
    return {suffix(row[0]): dict(zip(names, row)) for row in rows}


def checksum(value: Any) -> str:
    """SHA-256 of a JSON rendering (sorted keys, every value as text): stable across runs."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def quarantine(config: AnalyticsConfig, batch_id: str) -> list[tuple[str, list[str], list[str]]]:
    """``(raw_record, rule_ids, reason_codes)`` of the appointments quarantined for one batch."""
    with thrift_cursor() as cursor:
        rows = fetch_all(cursor, f"SELECT raw_record, rule_ids, reason_codes FROM "
                                 f"{config.space.staging_database}.quarantine_records "
                                 f"WHERE batch_id = '{batch_id}' AND source = 'appointments'")
    return [(raw, _array(rules), _array(reasons)) for raw, rules, reasons in rows]


def _array(value: Any) -> list[str]:
    """PyHive returns ARRAY<STRING> as its JSON text."""
    return json.loads(value) if isinstance(value, str) else list(value)
