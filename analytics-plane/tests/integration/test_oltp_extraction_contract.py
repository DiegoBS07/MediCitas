"""Extraction contract of the OLTP (Etapa 3; decisions D01.1–D01.4 and D09.1; contract C4).

Requires the OLTP stack migrated with scheduler V7 and catalog V4 and the demo seed (two or more
clinics). Run inside the analytics-tests container:
    docker compose run --rm analytics-tests pytest tests/integration/test_oltp_extraction_contract.py

Every write happens inside a transaction that is rolled back: the tests leave no trace in the OLTP.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
import pytest
from psycopg import errors

# Contract C4: the only columns each extraction login may read (source column names).
SCHEDULER_CONTRACT = {
    "appointments": {
        "id", "tenant_id", "professional_id", "service_id", "starts_at", "ends_at", "status",
        "rescheduled_from_id", "created_at", "updated_at", "cancelled_at", "outcome_recorded_at",
        "version", "change_xid",
    },
    "tenants": {"id", "slug", "name", "timezone", "version", "replicated_at"},
    "catalog_professionals": {"id", "tenant_id", "display_name", "specialty_id", "status", "version", "replicated_at"},
    "catalog_services": {
        "id", "tenant_id", "specialty_id", "name", "duration_minutes", "status", "version", "replicated_at",
    },
}
CATALOG_CONTRACT = {"specialties": {"id", "tenant_id", "name"}}

# Reads that must be refused to sch_etl_extractor: PII, free text, actor subjects, saga ids,
# identity links, clinical notes, the audit log and tables outside the contract (D09.1).
SCHEDULER_FORBIDDEN_READS = {
    "patient_id": "SELECT patient_id FROM appointments LIMIT 1",
    "cancel_reason": "SELECT cancel_reason FROM appointments LIMIT 1",
    "booked_by_subject": "SELECT booked_by_subject FROM appointments LIMIT 1",
    "cancelled_by_subject": "SELECT cancelled_by_subject FROM appointments LIMIT 1",
    "outcome_recorded_by_subject": "SELECT outcome_recorded_by_subject FROM appointments LIMIT 1",
    "saga_id": "SELECT saga_id FROM appointments LIMIT 1",
    "appointments_star": "SELECT * FROM appointments LIMIT 1",
    "keycloak_subject": "SELECT keycloak_subject FROM catalog_professionals LIMIT 1",
    "user_id": "SELECT user_id FROM catalog_professionals LIMIT 1",
    "clinical_notes": "SELECT 1 FROM clinical_notes LIMIT 1",
    "audit_log": "SELECT 1 FROM audit_log LIMIT 1",
    "outbox_messages": "SELECT 1 FROM outbox_messages LIMIT 1",
}
CATALOG_FORBIDDEN_READS = {
    "specialties_created_at": "SELECT created_at FROM specialties LIMIT 1",
    "specialties_star": "SELECT * FROM specialties LIMIT 1",
    "services": "SELECT 1 FROM services LIMIT 1",
    "professionals": "SELECT 1 FROM professionals LIMIT 1",
    "tenants": "SELECT 1 FROM tenants LIMIT 1",
}

SCHEDULER_WRITES = {
    "insert": "INSERT INTO tenants (id, slug, name, timezone, status, version) "
              "VALUES (gen_random_uuid(), 'x', 'x', 'UTC', 'active', 1)",
    "update": "UPDATE appointments SET status = status",
    "delete": "DELETE FROM appointments",
}
CATALOG_WRITES = {
    "insert": "INSERT INTO specialties (id, tenant_id, name) VALUES (gen_random_uuid(), gen_random_uuid(), 'xx')",
    "update": "UPDATE specialties SET name = name",
    "delete": "DELETE FROM specialties",
}

UPDATE_RETURNING = "RETURNING version, change_xid::text AS change_xid, change_xid = pg_current_xact_id() AS current_xid"


def _granted_columns(connection: psycopg.Connection, schema: str) -> dict[str, set[str]]:
    """Columns the current login may SELECT in ``schema``, from its own grants."""
    rows = connection.execute(
        """SELECT table_name, column_name FROM information_schema.column_privileges
           WHERE grantee = current_user AND table_schema = %s AND privilege_type = 'SELECT'""",
        (schema,),
    ).fetchall()
    granted: dict[str, set[str]] = {}
    for table, column in rows:
        granted.setdefault(table, set()).add(column)
    return granted


def _table_level_privileges(connection: psycopg.Connection, schema: str) -> list[tuple[str, str]]:
    return connection.execute(
        """SELECT table_name, privilege_type FROM information_schema.table_privileges
           WHERE grantee = current_user AND table_schema = %s""",
        (schema,),
    ).fetchall()


def _role_attributes(connection: psycopg.Connection) -> tuple[bool, bool]:
    return connection.execute(
        "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"
    ).fetchone()


@contextmanager
def _clinic_admin_transaction(runtime: psycopg.Connection, tenant_id: str) -> Iterator[psycopg.Connection]:
    """Tenant-scoped transaction as sch_clinic_admin, set up like the service's withTransaction
    (shared-plane/kernel/src/db/transaction.ts), and always rolled back."""
    with runtime.transaction(force_rollback=True):
        runtime.execute(
            "SELECT set_config('app.tenant_id', %s, true), set_config('role', 'sch_clinic_admin', true)",
            (tenant_id,),
        )
        yield runtime


@pytest.fixture
def appointment(scheduler_extractor: psycopg.Connection) -> dict[str, object]:
    """Any existing appointment, as the extractor sees it (id, tenant, version, change_xid)."""
    row = scheduler_extractor.execute(
        "SELECT id::text, tenant_id::text, version, change_xid::text FROM appointments ORDER BY id LIMIT 1"
    ).fetchone()
    assert row is not None, "the demo seed must contain appointments"
    appointment_id, tenant_id, version, change_xid = row
    return {"id": appointment_id, "tenant_id": tenant_id, "version": version, "change_xid": change_xid}


# ---------------------------------------------------------------------------------------------
# (a) and (b): version and change mark maintained by the database (D01.1, D01.2)
# ---------------------------------------------------------------------------------------------
@pytest.mark.e2("E2-1")
@pytest.mark.e2("E2-2")
@pytest.mark.parametrize(
    "assignments",
    [
        pytest.param("status = status, version = version + 1", id="service-path-increments-version"),
        pytest.param("status = status", id="update-without-version"),
        pytest.param("status = status, version = 1", id="update-forcing-a-stale-version"),
    ],
)
def test_every_update_advances_version_by_one_and_stamps_change_xid(
    scheduler_runtime: psycopg.Connection, appointment: dict[str, object], assignments: str
) -> None:
    """Preparation: an existing appointment; an UPDATE through the service's actor role
    (sch_clinic_admin, no privilege on change_xid) inside a rolled-back transaction.
    Expected: version = previous + 1 whatever the statement writes (also when the service path
    adds its own ``version + 1``, so it is never counted twice) and change_xid = the writing
    transaction, different from the previous mark.
    Requirement: E2-1 (monotonic version in the same business transaction), E2-2 (change mark)."""
    with _clinic_admin_transaction(scheduler_runtime, appointment["tenant_id"]) as transaction:
        version, change_xid, current_xid = transaction.execute(
            f"UPDATE appointments SET {assignments} WHERE id = %s {UPDATE_RETURNING}",
            (appointment["id"],),
        ).fetchone()

    assert version == appointment["version"] + 1
    assert change_xid != appointment["change_xid"]
    assert current_xid is True


@pytest.mark.e2("E2-1")
def test_rejected_transition_does_not_version_the_row(
    scheduler_runtime: psycopg.Connection, scheduler_extractor: psycopg.Connection
) -> None:
    """Preparation: a terminal appointment (cancelled/rescheduled/attended/no_show/released) and an
    invalid transition back to booked. Expected: the state machine (appointments_guard_update,
    which fires first) rejects it, so no version is consumed.
    Requirement: E2-1 (versions only for accepted business changes)."""
    row = scheduler_extractor.execute(
        """SELECT id::text, tenant_id::text FROM appointments
           WHERE status IN ('cancelled', 'rescheduled', 'attended', 'no_show', 'released')
           ORDER BY id LIMIT 1"""
    ).fetchone()
    assert row is not None, "the demo seed must contain appointments in a terminal state"
    appointment_id, tenant_id = row

    with pytest.raises(errors.CheckViolation):
        with _clinic_admin_transaction(scheduler_runtime, tenant_id) as transaction:
            transaction.execute("UPDATE appointments SET status = 'booked' WHERE id = %s", (appointment_id,))


# ---------------------------------------------------------------------------------------------
# (c): every clinic without a tenant context (D01.3)
# ---------------------------------------------------------------------------------------------
@pytest.mark.e2("E2-2")
@pytest.mark.e2("E2-10")
def test_scheduler_extractor_reads_every_clinic_without_tenant_context(
    scheduler_extractor: psycopg.Connection, scheduler_runtime: psycopg.Connection
) -> None:
    """Preparation: extractor session without app.tenant_id. Expected: it sees the appointments of
    every clinic (two or more), and per clinic exactly the rows the clinic itself sees through RLS.
    Requirement: E2-2/E2-10 (a dedicated minimum-privilege account reads all clinics)."""
    tenant_context = scheduler_extractor.execute("SELECT current_setting('app.tenant_id', true)").fetchone()[0]
    assert not tenant_context

    per_clinic = dict(
        scheduler_extractor.execute(
            "SELECT tenant_id::text, count(*) FROM appointments GROUP BY tenant_id"
        ).fetchall()
    )
    clinics = scheduler_extractor.execute("SELECT count(*) FROM tenants").fetchone()[0]
    assert len(per_clinic) >= 2
    assert clinics >= len(per_clinic)

    for tenant_id, extracted in per_clinic.items():
        with _clinic_admin_transaction(scheduler_runtime, tenant_id) as transaction:
            visible_to_clinic = transaction.execute("SELECT count(*) FROM appointments").fetchone()[0]
        assert extracted == visible_to_clinic, tenant_id


@pytest.mark.e2("E2-10")
def test_scheduler_extractor_reads_every_contract_column(scheduler_extractor: psycopg.Connection) -> None:
    """Preparation: SELECT of the C4 columns of each source table. Expected: every query succeeds.
    Requirement: E2-10 (the account can read what the extraction needs)."""
    for table, columns in SCHEDULER_CONTRACT.items():
        scheduler_extractor.execute(f"SELECT {', '.join(sorted(columns))} FROM {table} LIMIT 1").fetchall()


# ---------------------------------------------------------------------------------------------
# (d): PII and out-of-contract data refused (D09.1)
# ---------------------------------------------------------------------------------------------
@pytest.mark.e2("E2-10")
def test_scheduler_extractor_grants_are_exactly_the_contract(scheduler_extractor: psycopg.Connection) -> None:
    """Preparation: the login's own grants in information_schema. Expected: SELECT on exactly the
    C4 columns, no table-level privilege. Requirement: E2-10 (minimum privileges, no PII)."""
    assert _granted_columns(scheduler_extractor, "scheduling") == SCHEDULER_CONTRACT
    assert _table_level_privileges(scheduler_extractor, "scheduling") == []


@pytest.mark.e2("E2-10")
@pytest.mark.parametrize("query", SCHEDULER_FORBIDDEN_READS.values(), ids=SCHEDULER_FORBIDDEN_READS.keys())
def test_scheduler_extractor_cannot_read_outside_the_contract(
    scheduler_extractor: psycopg.Connection, query: str
) -> None:
    """Preparation: a read of a forbidden column or table. Expected: permission denied.
    Requirement: E2-10 (no notes, identifiers or contacts leave the OLTP)."""
    with pytest.raises(errors.InsufficientPrivilege):
        scheduler_extractor.execute(query)


# ---------------------------------------------------------------------------------------------
# (e): read-only login without RLS bypass (D01.3, D01.4)
# ---------------------------------------------------------------------------------------------
@pytest.mark.e2("E2-10")
def test_scheduler_extractor_session_is_read_only_and_bounded(scheduler_extractor: psycopg.Connection) -> None:
    """Preparation: the defaults of a fresh extractor session. Expected: read-only transactions,
    120 s statement timeout, 60 s idle-in-transaction timeout, service search path, no superuser
    and no BYPASSRLS. Requirement: E2-10."""
    def setting(name: str) -> str:
        return scheduler_extractor.execute(f"SHOW {name}").fetchone()[0]

    assert setting("default_transaction_read_only") == "on"
    assert setting("statement_timeout") == "2min"
    assert setting("idle_in_transaction_session_timeout") == "1min"
    assert setting("search_path") == "scheduling, app"
    assert _role_attributes(scheduler_extractor) == (False, False)


@pytest.mark.e2("E2-10")
@pytest.mark.parametrize("statement", SCHEDULER_WRITES.values(), ids=SCHEDULER_WRITES.keys())
def test_scheduler_extractor_cannot_write(scheduler_extractor: psycopg.Connection, statement: str) -> None:
    """Preparation: a write with the session defaults, then the same write in an explicit READ WRITE
    transaction. Expected: refused by the read-only default and, beneath it, by the missing
    privileges. Requirement: E2-10 (the extraction never modifies the OLTP)."""
    with pytest.raises(errors.ReadOnlySqlTransaction):
        scheduler_extractor.execute(statement)

    with pytest.raises(errors.InsufficientPrivilege):
        with scheduler_extractor.transaction(force_rollback=True):
            scheduler_extractor.execute("SET TRANSACTION READ WRITE")
            scheduler_extractor.execute(statement)


# ---------------------------------------------------------------------------------------------
# (f): catalog extractor limited to specialties(id, tenant_id, name)
# ---------------------------------------------------------------------------------------------
@pytest.mark.e2("E2-10")
def test_catalog_extractor_reads_specialties_of_every_clinic(catalog_extractor: psycopg.Connection) -> None:
    """Preparation: cat_etl_extractor session without app.tenant_id. Expected: the specialties of
    two or more clinics through the contract columns; grants are exactly specialties(id,
    tenant_id, name); same session defaults and attributes as the scheduler login.
    Requirement: E2-10."""
    clinics = catalog_extractor.execute(
        "SELECT count(DISTINCT tenant_id) FROM (SELECT id, tenant_id, name FROM specialties) AS s"
    ).fetchone()[0]

    assert clinics >= 2
    assert _granted_columns(catalog_extractor, "catalog") == CATALOG_CONTRACT
    assert _table_level_privileges(catalog_extractor, "catalog") == []
    assert catalog_extractor.execute("SHOW default_transaction_read_only").fetchone()[0] == "on"
    assert catalog_extractor.execute("SHOW search_path").fetchone()[0] == "catalog, app"
    assert _role_attributes(catalog_extractor) == (False, False)


@pytest.mark.e2("E2-10")
@pytest.mark.parametrize("query", CATALOG_FORBIDDEN_READS.values(), ids=CATALOG_FORBIDDEN_READS.keys())
def test_catalog_extractor_cannot_read_outside_the_contract(catalog_extractor: psycopg.Connection, query: str) -> None:
    """Preparation: a read outside specialties(id, tenant_id, name). Expected: permission denied.
    Requirement: E2-10."""
    with pytest.raises(errors.InsufficientPrivilege):
        catalog_extractor.execute(query)


@pytest.mark.e2("E2-10")
@pytest.mark.parametrize("statement", CATALOG_WRITES.values(), ids=CATALOG_WRITES.keys())
def test_catalog_extractor_cannot_write(catalog_extractor: psycopg.Connection, statement: str) -> None:
    """Preparation: a write with the defaults and in an explicit READ WRITE transaction.
    Expected: refused both times. Requirement: E2-10."""
    with pytest.raises(errors.ReadOnlySqlTransaction):
        catalog_extractor.execute(statement)

    with pytest.raises(errors.InsufficientPrivilege):
        with catalog_extractor.transaction(force_rollback=True):
            catalog_extractor.execute("SET TRANSACTION READ WRITE")
            catalog_extractor.execute(statement)
