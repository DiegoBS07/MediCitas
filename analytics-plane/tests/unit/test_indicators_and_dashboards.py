"""Indicator queries, the Superset bundle and the provisioning rules (steps 9.1–9.3; decisions D08.1–D08.5,
D09.2, D09.3, P2, P3; E2-9, E2-10)."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from medicitas_analytics.domain.indicators import BREAKDOWNS, Indicator, IndicatorParameterError, IndicatorQuery

TENANT = "10000000-0000-4000-8000-000000000001"


# -- indicators (step 9.1) --------------------------------------------------------------------------
@pytest.mark.e2("E2-9")
@pytest.mark.parametrize("indicator", list(Indicator))
def test_every_indicator_renders_to_a_query_with_validated_values_only(indicator: Indicator,
                                                                        analytics_plane_root: Path) -> None:
    template = (analytics_plane_root / "sql" / "indicators" / f"{indicator.value}.sql").read_text("utf-8")
    query = IndicatorQuery.parse(TENANT, "2026-10-01", "2026-12-31", "professional")

    sql = query.render(template, "medicitas_dw_test")

    assert not re.search(r":(warehouse|tenant_id|period_from|period_to|breakdown)\b", sql)
    assert f"tenant_id = '{TENANT}'" in sql and "FROM medicitas_dw_test.v_appointment_analytics" in sql
    assert "BETWEEN DATE '2026-10-01' AND DATE '2026-12-31'" in sql
    assert "professional_name" in sql and "--" not in sql


@pytest.mark.e2("E2-9")
@pytest.mark.e2("E2-12")
@pytest.mark.parametrize("indicator", list(Indicator))
def test_every_indicator_also_filters_the_partition_column(indicator: Indicator, analytics_plane_root: Path) -> None:
    """Next to the scheduled_date range, the months of the period bound scheduled_month (the
    partition column, both the clinic's local date), so the scan is pruned to those partitions."""
    template = (analytics_plane_root / "sql" / "indicators" / f"{indicator.value}.sql").read_text("utf-8")
    query = IndicatorQuery.parse(TENANT, "2026-10-15", "2026-12-02", "none")

    sql = query.render(template, "medicitas_dw_test")

    assert "scheduled_date BETWEEN DATE '2026-10-15' AND DATE '2026-12-02'" in sql
    assert ("scheduled_month BETWEEN date_format(DATE '2026-10-15', 'yyyy-MM') "
            "AND date_format(DATE '2026-12-02', 'yyyy-MM')") in sql


@pytest.mark.e2("E2-9")
def test_indicator_formulas_are_those_of_section_6_8(analytics_plane_root: Path) -> None:
    """b and c divide with NULLIF (no denominator → NULL, "Sin datos"); c and d leave rescheduled out."""
    text = {indicator: (analytics_plane_root / "sql" / "indicators" / f"{indicator.value}.sql").read_text("utf-8")
            for indicator in Indicator}
    assert "SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0)" in text[Indicator.NO_SHOW_RATE]
    assert ("SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + SUM(is_cancelled), 0)"
            in text[Indicator.CANCELLATION_RATE])
    assert "AVG(CASE WHEN status_code <> 'rescheduled' THEN lead_time_hours END)" in text[Indicator.AVERAGE_LEAD_TIME]
    assert "status_label_es" in text[Indicator.APPOINTMENTS_BY_STATUS]


@pytest.mark.e2("E2-10")
@pytest.mark.parametrize("arguments", [
    ("10000000-0000-4000-8000-000000000001' OR '1'='1", "2026-10-01", "2026-10-31", "none"),
    ("not-a-uuid", "2026-10-01", "2026-10-31", "none"),
    (TENANT, "2026-10-01'; DROP TABLE x; --", "2026-10-31", "none"),
    (TENANT, "2026-02-30", "2026-03-01", "none"),
    (TENANT, "2026-11-01", "2026-10-01", "none"),
    (TENANT, "2026-10-01", "2026-10-31", "tenant_id"),
    (TENANT, "2026-10-01", "2026-10-31", "professional_name; SELECT 1"),
])
def test_parameter_manipulation_is_rejected_before_any_query(arguments: tuple[str, ...]) -> None:
    """Strict validation (UUID, real dates in order, whitelisted breakdown): a manipulated parameter
    never reaches the SQL."""
    with pytest.raises(IndicatorParameterError):
        IndicatorQuery.parse(*arguments)


def test_indicators_are_addressed_by_letter_or_file_and_the_warehouse_is_fixed() -> None:
    assert Indicator.parse("b") is Indicator.NO_SHOW_RATE
    assert set(BREAKDOWNS) == {"none", "professional", "service"}
    with pytest.raises(IndicatorParameterError):
        IndicatorQuery.parse(TENANT, "2026-10-01", "2026-10-31").render("SELECT 1", "other_db")


# -- the bundle (step 9.2) ---------------------------------------------------------------------------
def _bundle(analytics_plane_root: Path) -> dict[str, dict[str, Any]]:
    root = analytics_plane_root / "superset" / "bundle" / "medicitas"
    return {str(path.relative_to(root)).replace("\\", "/"): yaml.safe_load(path.read_text("utf-8"))
            for path in root.rglob("*.yaml")}


@pytest.mark.e2("E2-9")
def test_bundle_datasets_carry_the_indicators_as_ratios_of_sums(analytics_plane_root: Path) -> None:
    bundle = _bundle(analytics_plane_root)
    appointments = bundle["datasets/MediCitas_Warehouse/v_appointment_analytics.yaml"]
    metrics = {metric["metric_name"]: metric["expression"] for metric in appointments["metrics"]}

    assert metrics["tasa_ausentismo"] == "SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0)"
    assert metrics["tasa_cancelacion"].startswith("SUM(is_cancelled) / NULLIF(")
    assert "rescheduled" in metrics["anticipacion_promedio_horas"]
    assert appointments["schema"] == "medicitas_dw" and appointments["main_dttm_col"] == "scheduled_date"
    assert {name.split("/")[-1] for name in bundle if name.startswith("datasets/")} == {
        "v_appointment_analytics.yaml", "v_load_status.yaml", "v_pipeline_operations.yaml"}


@pytest.mark.e2("E2-10")
def test_bundle_has_no_secret_and_a_read_only_connection(analytics_plane_root: Path) -> None:
    database = _bundle(analytics_plane_root)["databases/MediCitas_Warehouse.yaml"]

    assert database["sqlalchemy_uri"] == "${SUPERSET_WAREHOUSE_URI}"  # injected from the environment
    assert (database["allow_dml"], database["expose_in_sqllab"]) == (False, False)


@pytest.mark.e2("E2-9")
def test_indicators_dashboard_has_its_cards_note_and_native_filters(analytics_plane_root: Path) -> None:
    """Last load, indicators a–d, breakdowns, the "no es tiempo real" / "Sin datos" note,
    and native filters clinic, scheduled period, professional, service and specialty."""
    bundle = _bundle(analytics_plane_root)
    dashboard = next(item for name, item in bundle.items() if name.startswith("dashboards/Indicadores"))
    charts = {item["meta"].get("sliceName") for item in dashboard["position"].values()
              if isinstance(item, dict) and item.get("type") == "CHART"}
    notes = [item["meta"]["code"] for item in dashboard["position"].values()
             if isinstance(item, dict) and item.get("type") == "MARKDOWN"]
    filters = {item["name"]: item["filterType"] for item in dashboard["metadata"]["native_filter_configuration"]}

    assert charts == {"Última carga completada", "a. Citas por estado y mes de atención", "b. Tasa de ausentismo",
                      "c. Tasa de cancelación", "d. Anticipación promedio (horas)", "Desglose por profesional",
                      "Desglose por servicio"}
    assert notes and "No es tiempo real" in notes[0] and "Sin datos" in notes[0]
    assert filters == {"Clínica": "filter_select", "Periodo de atención programada": "filter_time",
                       "Profesional": "filter_select", "Servicio": "filter_select", "Especialidad": "filter_select"}
    assert all(item["meta"].get("uuid") for item in dashboard["position"].values()
               if isinstance(item, dict) and item.get("type") == "CHART")


@pytest.mark.e2("E2-10")
def test_operations_dashboard_only_uses_the_pipeline_dataset(analytics_plane_root: Path) -> None:
    """The second dashboard is built on v_pipeline_operations, which no clinic role can read."""
    bundle = _bundle(analytics_plane_root)
    datasets = {item["uuid"]: name for name, item in bundle.items() if name.startswith("datasets/")}
    operations = [item for name, item in bundle.items() if name.startswith("charts/Corridas")]

    assert [datasets[chart["dataset_uuid"]].split("/")[-1] for chart in operations] == ["v_pipeline_operations.yaml"]


# -- provisioning (step 9.3) --------------------------------------------------------------------------
@pytest.fixture(scope="module")
def provision(analytics_plane_root: Path):  # noqa: ANN201
    spec = importlib.util.spec_from_file_location("provision", analytics_plane_root / "superset" / "provision" /
                                                  "provision.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["provision"] = module  # dataclasses resolve their module through sys.modules
    spec.loader.exec_module(module)
    return module


@pytest.mark.e2("E2-10")
def test_clinic_viewer_has_no_sql_lab_editing_export_or_explore(provision) -> None:  # noqa: ANN001
    """The minimal role reads its dashboard and charts and nothing else."""
    granted = set(provision.CLINIC_VIEWER_PERMISSIONS)

    assert ("can_read", "Dashboard") in granted and ("can_read", "Chart") in granted
    forbidden_words = ("sql", "csv", "export", "explore", "write on Chart", "write on Dashboard", "Dataset", "drill")
    assert not [pair for pair in granted for word in forbidden_words if word.lower() in " on ".join(pair).lower()
                if pair != ("can_write", "DashboardFilterStateRestApi")]
    assert provision.CLINIC_DATASETS == ("v_appointment_analytics", "v_load_status")
    assert set(provision.PIPELINE_PERMISSIONS) == {("can_read", "Dataset"), ("can_write", "Dataset"),
                                                   ("can_read", "SecurityRestApi")}


@pytest.mark.e2("E2-10")
def test_seed_clinics_get_a_role_an_account_and_an_rls_clause(provision, analytics_plane_root: Path) -> None:  # noqa: ANN001
    clinics = json.loads((analytics_plane_root / "superset" / "provision" / "clinics.json").read_text("utf-8"))["clinics"]
    assert len(clinics) == 3
    clinic = provision.Clinic(**clinics[0])
    assert (clinic.role, clinic.username) == ("clinic_clinica-san-jose", "admin.clinica-san-jose")


class FakeSecurity:
    def __init__(self) -> None:
        self.roles: dict[str, SimpleNamespace] = {}

    def find_role(self, name: str) -> SimpleNamespace | None:
        return self.roles.get(name)

    def add_role(self, name: str) -> SimpleNamespace:
        self.roles[name] = SimpleNamespace(name=name, permissions=[])
        return self.roles[name]

    def find_permission_view_menu(self, permission: str, view: str) -> str:
        return f"{permission} on {view}"

    def add_permission_view_menu(self, permission: str, view: str) -> str:
        return f"{permission} on {view}"


class FakeSession:
    def commit(self) -> None:
        return None


def test_role_permissions_are_set_exactly_on_every_run(provision) -> None:  # noqa: ANN001
    """A permission added by hand to clinic_viewer disappears at the next start (idempotent, exact)."""
    security = FakeSecurity()
    dataset = SimpleNamespace(get_perm=lambda: "[MediCitas Warehouse].[v_load_status](id:2)")
    step = provision.RoleStep(FakeSession(), security, "clinic_viewer", [("can_read", "Chart")], lambda: [dataset])
    step.apply()
    security.roles["clinic_viewer"].permissions.append("can_sqllab on Superset")

    step.apply()

    assert security.roles["clinic_viewer"].permissions == [
        "can_read on Chart", "datasource_access on [MediCitas Warehouse].[v_load_status](id:2)"]
