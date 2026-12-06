"""Superset with restricted accounts: RLS, permissions, cache and gate (step 9.5; decisions D08.4, D09.2,
D09.3, P2; E2-9, E2-10, CA6, CA7).

Clinic accounts sign in like a browser (login form, then the CSRF token of the page), so every denial
below is an authorization decision of Superset, not a missing token. Data is read where Superset
reads it: the published ``main`` space through the Thrift Server.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import requests

from medicitas_analytics.application.publication.gate import PublicationGate
from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace
from medicitas_analytics.domain.indicators import Indicator, IndicatorQuery
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog, ThriftSqlRunner
from medicitas_analytics.jobs.run_indicator import run_indicator

BASE = os.environ.get("SUPERSET_URL", "http://superset:8088")
CLINICS = json.loads((Path(__file__).resolve().parents[2] / "superset" / "provision" / "clinics.json")
                     .read_text("utf-8"))["clinics"]
EXPOSED = ("v_appointment_analytics", "v_load_status", "v_pipeline_operations")
GATE_MESSAGE = "Capa analítica en publicación o recuperación"


class Account:
    """A Superset session as a browser has it: form login, then the page's CSRF token."""

    def __init__(self, username: str, password: str) -> None:
        self.username = username
        self.session = requests.Session()
        login_page = self.session.get(f"{BASE}/login/", timeout=30).text
        token = re.search(r'id="csrf_token"[^>]*value="([^"]+)"|name="csrf_token" type="hidden" value="([^"]+)"',
                          login_page)
        response = self.session.post(f"{BASE}/login/", data={
            "username": username, "password": password, "csrf_token": token.group(1) or token.group(2)}, timeout=30)
        assert response.ok and "/login" not in response.url, f"{username} could not sign in"
        page = self.session.get(f"{BASE}/superset/welcome/", timeout=30).text
        csrf = re.search(r'id="csrf_token"[^>]*value="([^"]+)"', page)
        self.session.headers.update({"X-CSRFToken": csrf.group(1), "Referer": BASE})

    def call(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        return self.session.request(method, f"{BASE}{path}", timeout=120, **kwargs)

    def data(self, dataset_id: int, columns: list[str], metrics: list[Any], filters: list[dict] | None = None,
             where: str = "", force: bool = False) -> requests.Response:
        return self.call("POST", "/api/v1/chart/data", json={
            "datasource": {"id": dataset_id, "type": "table"}, "force": force, "result_format": "json",
            "result_type": "full",
            "queries": [{"columns": columns, "metrics": metrics, "filters": filters or [], "row_limit": 1000,
                         "extras": {"where": where} if where else {}}]})


@pytest.fixture(scope="module")
def admin() -> Account:
    return Account(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])


@pytest.fixture(scope="module")
def clinics() -> dict[str, Account]:
    password = os.environ["SUPERSET_CLINIC_USER_PASSWORD"]
    return {clinic["tenant_id"]: Account(f"admin.{clinic['slug']}", password) for clinic in CLINICS}


@pytest.fixture(scope="module")
def datasets(admin: Account) -> dict[str, int]:
    result = admin.call("GET", "/api/v1/dataset/", params={"q": "(page_size:100)"}).json()["result"]
    return {item["table_name"]: item["id"] for item in result if item["schema"] == "medicitas_dw"}


def _rows(response: requests.Response) -> list[dict[str, Any]]:
    assert response.status_code == 200, response.text[:500]
    return response.json()["result"][0]["data"]


@pytest.mark.e2("E2-10")
@pytest.mark.ca("CA7")
def test_every_exposed_dataset_has_a_regular_rls_rule_for_every_clinic_role(admin: Account,
                                                                          datasets: dict[str, int]) -> None:
    rules = admin.call("GET", "/api/v1/rowlevelsecurity/", params={"q": "(page_size:100)"}).json()["result"]
    by_role = {role["name"]: rule for rule in rules for role in rule["roles"]}

    for clinic in CLINICS:
        rule = by_role[f"clinic_{clinic['slug']}"]
        assert rule["filter_type"] == "Regular"
        assert rule["clause"] == f"tenant_id = '{clinic['tenant_id']}'"
        assert {table["table_name"] for table in rule["tables"]} == set(EXPOSED)
    assert set(datasets) == set(EXPOSED)


@pytest.mark.e2("E2-10")
@pytest.mark.ca("CA7")
def test_chart_data_returns_only_the_own_clinic_even_with_manipulated_filters(
    clinics: dict[str, Account], datasets: dict[str, int],
) -> None:
    """Preparation: each clinic account queries the datasets of its dashboard asking for every clinic,
    filtering by another clinic's tenant_id, and with a custom WHERE that tries to widen the result.
    Expected: only its own rows (or none); never another clinic's. Requirement: CA7, E2-10 (la
    autorización no depende del filtro del dashboard)."""
    for tenant, account in clinics.items():
        other = next(clinic["tenant_id"] for clinic in CLINICS if clinic["tenant_id"] != tenant)
        for name in ("v_appointment_analytics", "v_load_status"):
            count = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "n"}
            own = _rows(account.data(datasets[name], ["tenant_id"], [count]))
            assert [row["tenant_id"] for row in own] == [tenant], (account.username, name)
            assert _rows(account.data(datasets[name], ["tenant_id"], [count],
                                      filters=[{"col": "tenant_id", "op": "==", "val": other}])) == []
            widened = _rows(account.data(datasets[name], ["tenant_id"], [count], where=f"tenant_id = '{other}' OR 1 = 1"))
            assert {row["tenant_id"] for row in widened} <= {tenant}, (account.username, name)


@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA7")
def test_a_cached_result_is_never_served_to_another_clinic(clinics: dict[str, Account],
                                                         datasets: dict[str, int]) -> None:
    """The same chart query by two clinic accounts gives two different, correct results; the second
    identical query of one account comes from the cache. Requirement: CA7 (caché), D08.4."""
    body = (datasets["v_appointment_analytics"], ["clinic_name"], ["citas", "tasa_ausentismo"])
    (first_tenant, first), (second_tenant, second) = list(clinics.items())[:2]

    one = first.data(*body, force=True)
    again = first.data(*body)
    other = second.data(*body)

    assert again.json()["result"][0]["is_cached"]
    names = {clinic["tenant_id"]: clinic["name"] for clinic in CLINICS}
    assert [row["clinic_name"] for row in _rows(one)] == [names[first_tenant]]
    assert [row["clinic_name"] for row in _rows(other)] == [names[second_tenant]]
    assert _rows(again) == _rows(one)


@pytest.mark.e2("E2-10")
@pytest.mark.ca("CA7")
def test_clinic_accounts_cannot_use_sql_lab_edit_export_or_open_other_data(
    clinics: dict[str, Account], datasets: dict[str, int],
) -> None:
    """D09.3 and P2: SQL Lab, editing a dataset or a chart, CSV export, the pipeline dataset, the
    dataset list and the operations dashboard are denied to a clinic account."""
    account = next(iter(clinics.values()))
    chart_id = account.call("GET", "/api/v1/dashboard/indicadores-citas/charts").json()["result"][0]["id"]

    assert account.call("POST", "/api/v1/sqllab/execute/", json={"database_id": 1, "sql": "SELECT 1"}).status_code == 403
    assert account.call("PUT", f"/api/v1/dataset/{datasets['v_appointment_analytics']}",
                        json={"description": "x"}).status_code == 403
    assert account.call("PUT", f"/api/v1/chart/{chart_id}", json={"slice_name": "x"}).status_code == 403
    assert account.call("POST", "/api/v1/chart/data", json={
        "datasource": {"id": datasets["v_appointment_analytics"], "type": "table"}, "result_format": "csv",
        "result_type": "full", "queries": [{"columns": ["clinic_name"], "metrics": []}]}).status_code == 403
    assert account.data(datasets["v_pipeline_operations"], ["run_id"], []).status_code == 403
    assert account.call("GET", "/api/v1/dataset/").status_code == 403
    assert account.call("GET", "/api/v1/dashboard/operacion-pipeline").status_code in (403, 404)
    assert account.call("GET", "/api/v1/dashboard/indicadores-citas").status_code == 200


@pytest.fixture
def main_gate() -> Iterator[PublicationGate]:
    config = AnalyticsConfig.from_environment(space=ExecutionSpace.MAIN.value)
    with ThriftSqlRunner(config.require_thrift()) as runner:
        gate = PublicationGate(MetastoreCatalog(runner, config.space), config.lake)
        assert gate.state() == "OPEN", "the main gate must be open before the test"
        try:
            yield gate
        finally:
            gate.unlock()


@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA6")
def test_while_the_gate_is_locked_charts_fail_and_the_error_is_not_cached(
    main_gate: PublicationGate, clinics: dict[str, Account], datasets: dict[str, int],
) -> None:
    """Preparation: the main gate is locked as during a publication. Expected: a clinic's chart query
    fails with the gate's message; once unlocked the same query answers fresh (not cached) and
    correctly. Requirement: E2-8/E2-9 (no resultados parciales), D08.4 (el error no se cachea)."""
    account = next(iter(clinics.values()))
    marker = uuid.uuid4().hex  # a query never asked before: no earlier cache entry can answer it
    query = (datasets["v_appointment_analytics"], ["status_label_es"], ["citas"])
    main_gate.lock()

    locked = account.data(*query, where=f"'{marker}' = '{marker}'")
    locked_again = account.data(*query, where=f"'{marker}' = '{marker}'")

    for response in (locked, locked_again):
        assert response.status_code >= 400 and GATE_MESSAGE in json.dumps(response.json(), ensure_ascii=False)
    main_gate.unlock()
    reopened = account.data(*query, where=f"'{marker}' = '{marker}'")
    assert reopened.status_code == 200 and not reopened.json()["result"][0]["is_cached"]
    assert sum(row["citas"] for row in _rows(reopened)) > 0


@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA6")
def test_dashboard_metrics_equal_the_versioned_indicator_queries(clinics: dict[str, Account],
                                                                 datasets: dict[str, int]) -> None:
    """The four Superset metrics and sql/indicators compute the same values for a clinic (one
    definition of each indicator, D08.1)."""
    tenant, account = next(iter(clinics.items()))
    config = AnalyticsConfig.from_environment(space=ExecutionSpace.MAIN.value)
    query = IndicatorQuery.parse(tenant, "2020-01-01", "2035-12-31")
    sql_dir = Path(__file__).resolve().parents[2] / "sql" / "indicators"
    values = {indicator: run_indicator(config, indicator, query, sql_dir)[1] for indicator in Indicator}

    (dashboard,) = _rows(account.data(datasets["v_appointment_analytics"], [], [
        "citas", "tasa_ausentismo", "tasa_cancelacion", "anticipacion_promedio_horas"], force=True))

    assert dashboard["citas"] == sum(row["citas"] for row in values[Indicator.APPOINTMENTS_BY_STATUS])
    assert dashboard["tasa_ausentismo"] == pytest.approx(values[Indicator.NO_SHOW_RATE][0]["tasa_ausentismo"])
    assert dashboard["tasa_cancelacion"] == pytest.approx(values[Indicator.CANCELLATION_RATE][0]["tasa_cancelacion"])
    assert dashboard["anticipacion_promedio_horas"] == pytest.approx(
        values[Indicator.AVERAGE_LEAD_TIME][0]["anticipacion_promedio_horas"])


@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA6")
def test_the_pipeline_invalidation_makes_charts_compute_again(clinics: dict[str, Account],
                                                               datasets: dict[str, int]) -> None:
    """After a publication the pipeline updates every exposed dataset (developers' decision, Etapa 0):
    a chart query cached before is computed again (new cache key) and then cached again."""
    account = next(iter(clinics.values()))
    body = (datasets["v_load_status"], ["clinic_name", "publication_id"], [])
    account.data(*body, force=True)
    assert account.data(*body).json()["result"][0]["is_cached"]

    result = subprocess.run([sys.executable, "-m", "medicitas_analytics.jobs.invalidate_superset_cache", "--env",
                             "main"], capture_output=True, text=True, timeout=300)

    assert result.returncode == 0 and '"status": "invalidated"' in result.stdout, result.stdout[-2000:]
    after = account.data(*body)
    assert not after.json()["result"][0]["is_cached"]
    assert account.data(*body).json()["result"][0]["is_cached"]


@pytest.mark.slow
@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA6")
def test_after_a_batch_the_last_load_card_and_the_charts_show_the_new_publication(
    clinics: dict[str, Account], datasets: dict[str, int],
) -> None:
    """Preparation: a clinic account has the last-load card cached; an incremental DAG run publishes a
    new batch in main (it ends with invalidate_superset_cache). Expected: without forcing, the card
    shows the new publication and its time, freshly computed. Requirement: E2-9 (mostrar cuándo se
    actualizó), D08.4 (invalidación tras publicar)."""
    import time

    tenant, account = next(iter(clinics.items()))
    body = (datasets["v_load_status"], ["publication_id", "completed_at_utc"], [])
    (before,) = _rows(account.data(*body, force=True))
    assert account.data(*body).json()["result"][0]["is_cached"]

    api = os.environ["AIRFLOW_API_URL"]
    token = requests.post(f"{api}/auth/token", json={"username": os.environ["AIRFLOW_ADMIN_USERNAME"],
                                                     "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]}, timeout=30)
    airflow = requests.Session()
    airflow.headers["Authorization"] = f"Bearer {token.json()['access_token']}"
    dag = f"{api}/api/v2/dags/medicitas_olap_pipeline"
    was_paused = airflow.get(dag, timeout=30).json()["is_paused"]
    airflow.patch(dag, json={"is_paused": False}, timeout=30).raise_for_status()
    run_id = f"it_superset_refresh_{int(time.time())}"
    try:
        airflow.post(f"{dag}/dagRuns", json={"dag_run_id": run_id, "logical_date": None,
                                             "conf": {"mode": "incremental", "env": "main"}}, timeout=30).raise_for_status()
        deadline = time.monotonic() + 1500
        while time.monotonic() < deadline:
            state = airflow.get(f"{dag}/dagRuns/{run_id}", timeout=30).json()["state"]
            if state in ("success", "failed"):
                break
            time.sleep(10)
    finally:
        airflow.patch(dag, json={"is_paused": was_paused}, timeout=30)
    assert state == "success"

    after = account.data(*body)
    (row,) = _rows(after)
    assert not after.json()["result"][0]["is_cached"]
    assert row["publication_id"] != before["publication_id"]
    assert row["completed_at_utc"] > before["completed_at_utc"]
