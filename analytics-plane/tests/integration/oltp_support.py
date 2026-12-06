"""Helpers of the integration tests that act on the OLTP and on extracted batches."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg

from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.infrastructure.raw import RawBatchInspector


def act_as_clinic_admin(connection: psycopg.Connection, tenant_id: str) -> None:
    """Inside an open transaction: tenant context and actor role, as the service's withTransaction
    does (shared-plane/kernel/src/db/transaction.ts)."""
    connection.execute(
        "SELECT set_config('app.tenant_id', %s, true), set_config('role', 'sch_clinic_admin', true)",
        (tenant_id,),
    )


@contextmanager
def clinic_admin_transaction(connection: psycopg.Connection, tenant_id: str,
                             rollback: bool = True) -> Iterator[psycopg.Connection]:
    """Tenant-scoped transaction as sch_clinic_admin; rolled back unless ``rollback=False``."""
    with connection.transaction(force_rollback=rollback):
        act_as_clinic_admin(connection, tenant_id)
        yield connection


def extract_and_validate(extractor: ExtractBatch, validator: ValidateRawBatch, mode: ExtractionMode) -> str:
    """One batch through the protocol up to VALIDATED (checkpoint advanced); returns its id."""
    batch_id = extractor.run(mode).batch_id
    outcomes = validator.run(batch_id=batch_id)
    assert [outcome.valid for outcome in outcomes] == [True], outcomes
    return batch_id


def appointments_by_id(inspector: RawBatchInspector, batch_id: str) -> dict[str, dict[str, Any]]:
    return {record["appointment_id"]: record for record in inspector.iter_records("appointments", batch_id)}


def source_counts(scheduler: psycopg.Connection, catalog: psycopg.Connection) -> dict[str, int]:
    """Current row count of every source, read with the extraction logins."""
    def count(connection: psycopg.Connection, table: str) -> int:
        return connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    return {
        "appointments": count(scheduler, "scheduling.appointments"),
        "clinics": count(scheduler, "scheduling.tenants"),
        "professionals": count(scheduler, "scheduling.catalog_professionals"),
        "services": count(scheduler, "scheduling.catalog_services"),
        "specialties": count(catalog, "catalog.specialties"),
    }
