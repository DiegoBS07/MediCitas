"""CA1: the analytical layer survives restarts (step 10.4; D01.x catalog, D05.2, D08.5; E2-7, E2-11).

These checks read the ``main`` space and Superset only (no writes). The acceptance procedure runs
them twice: after the initial load, and again after restarting the services that hold state in
memory, from the host:

    docker compose restart hive-metastore spark-thrift-server superset
    docker compose run --rm analytics-tests pytest tests/acceptance/test_ca1_persistence.py

so every assertion is made from a session opened after the restart: the tables and views are found
by name in the persistent catalog, the published data is the latest completed publication of the
control database, and Superset still has its dashboards, roles and RLS rules (metadata in its
PostgreSQL database). The full "pila desde cero" run (``docker compose down -v`` + ``up --build``)
is the same procedure on a fresh stack, documented in ``docs/analytics/testing.md``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import requests
from space_support import connect
from thrift_support import fetch_all, scalar, thrift_cursor

from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.warehouse import FACT_APPOINTMENT

pytestmark = [pytest.mark.ca("CA1"), pytest.mark.e2("E2-7"), pytest.mark.e2("E2-11")]

SUPERSET = os.environ.get("SUPERSET_URL", "http://superset:8088")
CLINICS = json.loads((Path(__file__).resolve().parents[2] / "superset" / "provision" / "clinics.json")
                     .read_text("utf-8"))["clinics"]
EXPOSED = ("v_appointment_analytics", "v_load_status", "v_pipeline_operations")


def test_the_published_warehouse_is_found_by_name_from_a_new_session(main_config: AnalyticsConfig) -> None:
    """Preparation: the main space loaded by the DAG at least once. Expected: a new Thrift session
    finds the fact, the dimensions and the three exposed views in the persistent catalog, the gate is
    OPEN, and v_load_status shows the latest COMPLETED publication of the control database.
    Requirement: E2-7 (catálogo persistente), CA1."""
    warehouse, meta = main_config.space.warehouse_database, main_config.space.meta_database
    with connect(main_config.control) as connection:
        latest = connection.execute(
            f"SELECT publication_id FROM {main_config.control_schema}.publication WHERE status = 'COMPLETED' "
            f"ORDER BY finished_at DESC NULLS LAST LIMIT 1").fetchone()
    assert latest is not None, "load the main space first (DAG run mode=initial)"
    with thrift_cursor() as cursor:
        tables = {row[1] for row in fetch_all(cursor, f"SHOW TABLES IN {warehouse}")}
        gate = scalar(cursor, f"SELECT state FROM {meta}.publication_gate")
        published = {row[0] for row in fetch_all(cursor, f"SELECT DISTINCT publication_id FROM {warehouse}.v_load_status")}
        facts = scalar(cursor, f"SELECT COUNT(*) FROM {warehouse}.v_appointment_analytics")

    assert {FACT_APPOINTMENT, "dim_professional", "dim_clinic", *EXPOSED} <= tables
    assert gate == "OPEN" and published == {latest[0]} and facts > 0


@pytest.mark.e2("E2-10")
def test_superset_keeps_dashboards_roles_and_rls_rules() -> None:
    """Expected: the administrator finds both dashboards, every clinic role and one Regular RLS rule
    per clinic role covering every exposed dataset, as provisioned. Requirement: E2-11 (estado
    persistente de Superset), E2-10, CA1."""
    login = requests.post(f"{SUPERSET}/api/v1/security/login", timeout=30, json={
        "username": os.environ["SUPERSET_ADMIN_USERNAME"], "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
        "provider": "db", "refresh": False})
    assert login.status_code == 200
    headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

    def get(path: str) -> list[dict]:
        response = requests.get(f"{SUPERSET}{path}", headers=headers, params={"q": "(page_size:100)"}, timeout=60)
        assert response.status_code == 200, (path, response.status_code)
        return response.json()["result"]

    assert {"indicadores-citas", "operacion-pipeline"} <= {item.get("slug") for item in get("/api/v1/dashboard/")}
    rules = get("/api/v1/rowlevelsecurity/")
    for clinic in CLINICS:
        role = f"clinic_{clinic['slug']}"
        mine = [rule for rule in rules if role in {item["name"] for item in rule["roles"]}]
        assert len(mine) == 1 and mine[0]["filter_type"] == "Regular", role
        assert {table["table_name"] for table in mine[0]["tables"]} >= set(EXPOSED), role
