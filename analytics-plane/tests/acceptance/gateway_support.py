"""Operations of the OLTP through the API gateway for CA2 (step 10.4), ported from the Etapa 1
acceptance support (``tests/acceptance/support/{api,fixture,clock}.ts``).

- Tokens: password grant of the local-evaluation client ``medicitas-cli`` for a seeded demo user
  (``MEDICITAS_DEMO_USER_PASSWORD``). Keycloak writes its public issuer into every token
  (``KC_HOSTNAME``), so a token obtained through the internal name is accepted by the gateway.
- Every API call goes through the gateway (``GATEWAY_URL``), never to a service directly.
- "Clock": the API refuses to book in the past and to record an outcome before the start, so a past
  booked appointment is inserted with the scheduler runtime login acting as ``sch_clinic_admin``
  inside a tenant-scoped transaction, exactly as the service writes (RLS, exclusion constraints,
  schedule and duration triggers still validate it). It is the only step that bypasses the API, as
  in the Etapa 1 suite.
"""

from __future__ import annotations

import base64
import json
import os
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

import psycopg
import requests

TIMEZONE_OFFSET = "-06:00"  # America/Costa_Rica, no DST
LOCAL = timezone(timedelta(hours=-6))
RECEPTIONIST = "carlos.jimenez@sanjose.medicitas.test"
TIMEOUT = 30


class GatewayError(AssertionError):
    pass


@dataclass(frozen=True)
class Session:
    token: str
    tenant_id: str
    subject: str


def login(username: str = RECEPTIONIST) -> Session:
    response = requests.post(
        f"{os.environ['KEYCLOAK_URL']}/realms/medicitas/protocol/openid-connect/token", timeout=TIMEOUT,
        data={"grant_type": "password", "client_id": "medicitas-cli", "username": username,
              "password": os.environ["MEDICITAS_DEMO_USER_PASSWORD"]})
    if response.status_code != 200:
        raise GatewayError(f"token for {username}: HTTP {response.status_code}")
    token = response.json()["access_token"]
    claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))
    return Session(token, claims["tenant_id"], claims["sub"])


def call(session: Session, method: str, path: str, expected: int, body: Any = None,
         idempotent: bool = False) -> Any:
    headers = {"Authorization": f"Bearer {session.token}", "X-Correlation-Id": str(uuid.uuid4())}
    if idempotent:
        headers["Idempotency-Key"] = f"analytics-ca2-{uuid.uuid4()}"
    response = requests.request(method, f"{os.environ['GATEWAY_URL']}{path}", headers=headers, json=body,
                                timeout=TIMEOUT)
    if response.status_code != expected:
        code = response.json().get("code") if response.content else None
        raise GatewayError(f"{method} {path}: expected HTTP {expected}, got {response.status_code} {code or ''}")
    return response.json()["data"] if response.content else None


def free_slots(session: Session, professional_id: str, service_id: str, count: int,
               first_day: int = 2, last_day: int = 40) -> list[str]:
    """``count`` free future start instants of a professional for a service (availability API)."""
    slots: list[str] = []
    today = datetime.now(LOCAL).date()
    for offset in range(first_day, last_day):
        day = (today + timedelta(days=offset)).isoformat()
        found = call(session, "GET", f"/api/v1/availability?professionalId={professional_id}"
                                     f"&serviceId={service_id}&date={day}", 200)
        slots += [slot["startAt"] for slot in found["slots"]][: count - len(slots)]
        if len(slots) == count:
            return slots
    raise GatewayError(f"only {len(slots)} free slots found for {professional_id}")


def book(session: Session, patient_id: str, professional_id: str, service_id: str, start_at: str) -> dict[str, Any]:
    return call(session, "POST", "/api/v1/appointments", 201, idempotent=True, body={
        "patient": {"id": patient_id}, "professionalId": professional_id, "serviceId": service_id,
        "startAt": start_at})


def insert_past_appointment(connection: psycopg.Connection, session: Session, patient_id: str,
                            professional_id: str, service_id: str, duration_minutes: int,
                            blocks: list[dict[str, Any]]) -> str:
    """A booked appointment that already started (2–30 days ago), on the professional's weekly
    schedule; tries the next candidate when a constraint refuses one (busy slot)."""
    today = datetime.now(LOCAL).date()
    for days_ago in range(2, 31):
        day: date = today - timedelta(days=days_ago)
        for block in (item for item in blocks if item["dayOfWeek"] == day.isoweekday()):
            start = datetime.fromisoformat(f"{day.isoformat()}T{block['startTime']}:00{TIMEZONE_OFFSET}")
            end = datetime.fromisoformat(f"{day.isoformat()}T{block['endTime']}:00{TIMEZONE_OFFSET}")
            while start + timedelta(minutes=duration_minutes) <= end:
                appointment_id = str(uuid.uuid4())
                try:
                    with connection.transaction():
                        connection.execute(
                            "SELECT set_config('app.tenant_id', %s, true), set_config('role', 'sch_clinic_admin', true)",
                            (session.tenant_id,))
                        connection.execute(
                            "INSERT INTO scheduling.appointments (id, tenant_id, patient_id, professional_id, "
                            "service_id, slot, status, booked_by_subject) VALUES (%s, %s, %s, %s, %s, "
                            "tstzrange(%s::timestamptz, %s::timestamptz + make_interval(mins => %s), '[)'), "
                            "'booked', %s)",
                            (appointment_id, session.tenant_id, patient_id, professional_id, service_id,
                             start, start, duration_minutes, session.subject))
                    return appointment_id
                except psycopg.Error:
                    start += timedelta(minutes=15)
    raise GatewayError("no free past slot on the professional's schedule")
