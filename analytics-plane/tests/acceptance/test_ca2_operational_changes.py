"""CA2: changes made through the application reach the analytical layer (step 10.4; E2-1, E2-6).

Preparation of the module: the ``test`` space is emptied and loaded from the OLTP with an initial DAG
run. Then, through the API gateway as the seeded receptionist of Clínica San José: an appointment is
booked and cancelled, another is booked and rescheduled, and an outcome is recorded on an
appointment that already started. One incremental DAG run follows. The tests read the published
facts through the Thrift Server (the endpoint Superset uses).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass, replace
from typing import Any

import pytest
from conftest import trigger_and_wait
from gateway_support import Session, book, call, free_slots, insert_past_appointment, login
from space_support import connect, empty_test_space
from thrift_support import thrift_cursor
from warehouse_support import reset_test_warehouse

from medicitas_analytics.config import AnalyticsConfig, PostgresConnection

pytestmark = [pytest.mark.slow, pytest.mark.ca("CA2"), pytest.mark.e2("E2-1"), pytest.mark.e2("E2-8"), pytest.mark.e2("E2-6")]

REASON = "Analytics CA2 acceptance test (synthetic)"


@dataclass(frozen=True)
class Operations:
    cancelled: str
    attended: str
    rescheduled: str
    successor: str
    facts: dict[str, dict[str, Any]]
    facts_before: dict[str, dict[str, Any]]


def _facts(config: AnalyticsConfig, ids: list[str]) -> dict[str, dict[str, Any]]:
    quoted = ", ".join(f"'{identifier}'" for identifier in ids)
    with thrift_cursor() as cursor:
        cursor.execute(
            f"SELECT appointment_id, status_code, cancelled_date_key, outcome_date_key, is_attended, is_cancelled, "
            f"rescheduled_from_appointment_id, rescheduled_to_appointment_id, applied_version "
            f"FROM {config.space.warehouse_database}.v_appointment_analytics WHERE appointment_id IN ({quoted})")
        names = [column[0].split(".")[-1] for column in cursor.description]
        return {row[0]: dict(zip(names, row)) for row in cursor.fetchall()}


@pytest.fixture(scope="module")
def operations(test_config: AnalyticsConfig, airflow) -> Iterator[Operations]:  # noqa: ANN001
    empty_test_space(test_config)
    reset_test_warehouse(test_config)
    trigger_and_wait(airflow, "ca2_initial", {"mode": "initial", "env": "test"})

    session: Session = login()
    professional = next(item for item in call(session, "GET", "/api/v1/professionals", 200) if item["status"] == "active")
    pid = professional["professionalId"]
    offered = {item["serviceId"] for item in call(session, "GET", f"/api/v1/professionals/{pid}/services", 200)}
    service = next(item for item in call(session, "GET", "/api/v1/services", 200)
                   if item["serviceId"] in offered and item["status"] == "active")
    sid = service["serviceId"]
    patient = call(session, "GET", "/api/v1/patients", 200)[0]["patientId"]

    first, second, target = free_slots(session, pid, sid, 3)
    cancelled = book(session, patient, pid, sid, first)["appointmentId"]
    call(session, "POST", f"/api/v1/appointments/{cancelled}/cancel", 200, body={"reason": REASON})
    original = book(session, patient, pid, sid, second)["appointmentId"]
    moved = call(session, "POST", f"/api/v1/appointments/{original}/reschedule", 200, body={"startAt": target})
    successor = moved["current"]["appointmentId"]

    blocks = call(session, "GET", f"/api/v1/professionals/{pid}/weekly-schedule", 200)["blocks"]
    runtime = replace(PostgresConnection.from_airflow_json(os.environ["AIRFLOW_CONN_OLTP_SCHEDULER"]),
                      user="sch_app", password=os.environ["SCH_DB_APP_PASSWORD"])
    with connect(runtime) as connection:
        attended = insert_past_appointment(connection, session, patient, pid, sid, service["durationMinutes"], blocks)
    ids = [cancelled, attended, original, successor]
    before = _facts(test_config, ids)
    call(session, "POST", f"/api/v1/appointments/{attended}/outcome", 200, body={"outcome": "attended"})

    trigger_and_wait(airflow, "ca2_incremental", {"mode": "incremental", "env": "test"})
    yield Operations(cancelled, attended, original, successor, _facts(test_config, ids), before)

    # Frees the slot taken by the successor (the other appointments are already final).
    call(session, "POST", f"/api/v1/appointments/{successor}/cancel", 200, body={"reason": REASON})


def test_a_cancellation_and_an_outcome_reach_the_facts(operations: Operations) -> None:
    """Preparation: through the gateway, an appointment booked and cancelled after the initial load,
    and an outcome recorded on a booked appointment that already started. Expected: after one
    incremental DAG run the facts read cancelled (with its cancellation date) and attended (with its
    outcome date and a later version). Requirement: E2-1 (cambios capturados), E2-6, CA2."""
    cancelled, attended = operations.facts[operations.cancelled], operations.facts[operations.attended]

    assert operations.cancelled not in operations.facts_before  # booked after the initial load
    assert (cancelled["status_code"], cancelled["is_cancelled"]) == ("cancelled", 1)
    assert cancelled["cancelled_date_key"] > 0
    assert (attended["status_code"], attended["is_attended"]) == ("attended", 1)
    assert attended["outcome_date_key"] > 0 and attended["applied_version"] >= 2


def test_a_reschedule_links_both_identities(operations: Operations) -> None:
    """Preparation: an appointment booked and rescheduled through the gateway (one transaction in the
    OLTP: the old one becomes rescheduled, a new identity is booked). Expected: both facts exist and
    are linked in both directions (rescheduled_to on the old one, rescheduled_from on the new one).
    Requirement: E2-1, CA2 (reprogramación con vínculo de identidades)."""
    old, new = operations.facts[operations.rescheduled], operations.facts[operations.successor]

    assert old["status_code"] == "rescheduled" and old["rescheduled_to_appointment_id"] == operations.successor
    assert new["status_code"] == "booked" and new["rescheduled_from_appointment_id"] == operations.rescheduled
