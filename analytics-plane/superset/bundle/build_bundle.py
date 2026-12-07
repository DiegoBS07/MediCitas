"""Builds the versioned Superset bundle of the analytics plane (step 9.2; decisions D08.1–D08.4, P2, P3).

A developer tool, not part of ``docker compose up``: it creates (or updates) the datasets, charts and
dashboards through Superset's REST API as the administrator, then exports them with
``GET /api/v1/dashboard/export/`` and writes the YAML into ``superset/bundle/medicitas/``, replacing the
connection URI with ``${SUPERSET_WAREHOUSE_URI}``. ``superset-init`` imports that folder on every start,
so the bundle in the repository is the source of truth; run this again only to change the dashboards:

    docker compose run --rm -v ./analytics-plane/superset/bundle:/out analytics-tests \\
        python /opt/medicitas/analytics-plane/superset/bundle/build_bundle.py --out /out/medicitas

Content (labels in Spanish, D12.3):

- datasets ``v_appointment_analytics`` (metrics of section 6.8 as ratios of sums, ``NULLIF`` → "Sin
  datos"), ``v_load_status`` and ``v_pipeline_operations`` (schema ``medicitas_dw``);
- dashboard **Indicadores de citas**: last load card, indicators a–d with titles and units, breakdown
  tables by professional and by service, a note (not real time, "Sin datos" legend) and native filters:
  clinic (P3), scheduled care period, professional, service, specialty;
- dashboard **Operación del pipeline** (P2): pipeline runs; built on ``v_pipeline_operations``, which no
  clinic role can read.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import shutil
import zipfile
from pathlib import Path
from typing import Any

import requests

DATABASE_NAME = "MediCitas Warehouse"
SCHEMA = "medicitas_dw"
URI_PLACEHOLDER = "${SUPERSET_WAREHOUSE_URI}"
TIME_COLUMN = "scheduled_date"

# Indicators of section 6.8 (single definition; the SQL of sql/indicators uses the same formulas).
METRICS: list[dict[str, Any]] = [
    {"metric_name": "citas", "verbose_name": "Citas", "expression": "COUNT(*)", "d3format": ",d",
     "description": "a. Cantidad de citas (reprogramada es un estado propio)"},
    {"metric_name": "tasa_ausentismo", "verbose_name": "Tasa de ausentismo", "d3format": ".1%",
     "expression": "SUM(is_no_show) / NULLIF(SUM(is_attended) + SUM(is_no_show), 0)",
     "description": "b. Ausentes / (atendidas + ausentes); sin desenlaces → Sin datos"},
    {"metric_name": "tasa_cancelacion", "verbose_name": "Tasa de cancelación", "d3format": ".1%",
     "expression": "SUM(is_cancelled) / NULLIF(SUM(is_booked) + SUM(is_attended) + SUM(is_no_show) + "
                   "SUM(is_cancelled), 0)",
     "description": "c. Canceladas / (reservadas + atendidas + ausentes + canceladas); excluye reprogramadas"},
    {"metric_name": "anticipacion_promedio_horas", "verbose_name": "Anticipación promedio (horas)", "d3format": ",.1f",
     "expression": "AVG(CASE WHEN status_code <> 'rescheduled' THEN lead_time_hours END)",
     "description": "d. Horas entre la creación y la atención programada; excluye reprogramadas"},
]
# Spanish labels of the columns shown in charts and filters (D12.3).
COLUMN_LABELS: dict[str, str] = {
    "clinic_name": "Clínica", "status_label_es": "Estado", "scheduled_month": "Mes de atención",
    "scheduled_date": "Fecha de atención", "created_date": "Fecha de reserva", "professional_name": "Profesional",
    "professional_specialty": "Especialidad del profesional", "service_name": "Servicio",
    "service_specialty": "Especialidad del servicio", "completed_at_utc": "Completada (UTC)",
    "publication_id": "Publicación", "run_id": "Corrida", "status": "Estado", "rows_read": "Leídas",
    "rows_valid": "Válidas", "rows_rejected": "Rechazadas", "rows_applied": "Aplicadas",
    "finished_at_utc": "Terminada (UTC)", "lead_time_hours": "Anticipación (horas)",
}
NO_FILTER = [{"clause": "WHERE", "subject": TIME_COLUMN, "operator": "TEMPORAL_RANGE", "comparator": "No filter",
              "expressionType": "SIMPLE"}]


class Superset:
    def __init__(self, base: str, username: str, password: str) -> None:
        self.base = base.rstrip("/")
        self.session = requests.Session()
        login = self.session.post(f"{self.base}/api/v1/security/login", json={
            "username": username, "password": password, "provider": "db", "refresh": False}, timeout=30)
        login.raise_for_status()
        self.session.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
        csrf = self.session.get(f"{self.base}/api/v1/security/csrf_token/", timeout=30)
        csrf.raise_for_status()
        self.session.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": self.base})

    def call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.session.request(method, f"{self.base}{path}", timeout=120, **kwargs)
        if response.status_code >= 300:
            raise RuntimeError(f"{method} {path} → {response.status_code}: {response.text[:1500]}")
        return response.json() if "json" in response.headers.get("content-type", "") else response.content

    def find(self, resource: str, column: str, value: str) -> dict[str, Any] | None:
        query = f"(filters:!((col:{column},opr:eq,value:'{value}')))"
        result = self.call("GET", f"/api/v1/{resource}/", params={"q": query})["result"]
        return result[0] if result else None


def ensure_dataset(api: Superset, database_id: int, table: str, metrics: list[dict[str, Any]]) -> int:
    found = api.find("dataset", "table_name", table)
    dataset_id = found["id"] if found else api.call("POST", "/api/v1/dataset/", json={
        "database": database_id, "schema": SCHEMA, "table_name": table})["id"]
    api.call("PUT", f"/api/v1/dataset/{dataset_id}/refresh")
    detail = api.call("GET", f"/api/v1/dataset/{dataset_id}")["result"]
    temporal = {TIME_COLUMN, "created_date", "completed_at_utc", "finished_at_utc"}
    columns = [{key: column[key] for key in ("id", "column_name", "type", "filterable", "groupby", "is_active")
                if key in column} | {"is_dttm": column["column_name"] in temporal or bool(column.get("is_dttm")),
                                     "verbose_name": COLUMN_LABELS.get(column["column_name"])}
               for column in detail["columns"]]
    existing = {metric["metric_name"]: metric["id"] for metric in detail["metrics"]}
    payload_metrics = [{**metric, **({"id": existing[metric["metric_name"]]} if metric["metric_name"] in existing
                                     else {})} for metric in metrics]
    keep = [{"id": metric["id"], "metric_name": metric["metric_name"], "expression": metric["expression"]}
            for metric in detail["metrics"] if metric["metric_name"] not in {m["metric_name"] for m in metrics}]
    body: dict[str, Any] = {"columns": columns, "metrics": payload_metrics + keep,
                            "description": "Vista protegida por la compuerta de publicación (D05.3)"}
    if table == "v_appointment_analytics":
        body["main_dttm_col"] = TIME_COLUMN
    api.call("PUT", f"/api/v1/dataset/{dataset_id}?override_columns=true", json=body)
    return dataset_id


def ensure_dashboard(api: Superset, slug: str, title: str) -> int:
    found = api.find("dashboard", "slug", slug)
    if found:
        return found["id"]
    return api.call("POST", "/api/v1/dashboard/", json={"dashboard_title": title, "slug": slug, "published": True})["id"]


def ensure_chart(api: Superset, name: str, dataset_id: int, dashboard_id: int, viz: str,
                 params: dict[str, Any]) -> int:
    body = {"slice_name": name, "viz_type": viz, "datasource_id": dataset_id, "datasource_type": "table",
            "params": json.dumps({"viz_type": viz, "datasource": f"{dataset_id}__table", **params}),
            "dashboards": [dashboard_id]}
    found = api.find("chart", "slice_name", name)
    if found:
        api.call("PUT", f"/api/v1/chart/{found['id']}", json=body)
        return found["id"]
    return api.call("POST", "/api/v1/chart/", json=body)["id"]


def big_number(metric: str, subheader: str, number_format: str) -> dict[str, Any]:
    return {"metric": metric, "adhoc_filters": NO_FILTER, "subheader": subheader, "y_axis_format": number_format,
            "header_font_size": 0.3, "subheader_font_size": 0.125, "force_timestamp_formatting": False}


def table(groupby: list[str], metrics: list[str], filters: list[dict[str, Any]] | None = None,
          order_by: str | None = None) -> dict[str, Any]:
    return {"query_mode": "aggregate", "groupby": groupby, "metrics": metrics, "all_columns": [],
            "adhoc_filters": filters if filters is not None else NO_FILTER, "row_limit": 1000,
            "order_desc": True, "timeseries_limit_metric": order_by or (metrics[0] if metrics else None),
            "table_timestamp_format": "%Y-%m-%d %H:%M", "show_cell_bars": False, "include_search": False}


def chart_identities(api: Superset) -> dict[int, tuple[str, str]]:
    """chart id → (uuid, name): the layout must carry both, or the export treats the charts as
    orphans and the import cannot remap them to the ids of another Superset."""
    result = api.call("GET", "/api/v1/chart/", params={"q": "(columns:!(id,uuid,slice_name),page_size:100)"})["result"]
    return {item["id"]: (item["uuid"], item["slice_name"]) for item in result}


def layout(title: str, rows: list[list[tuple[str, Any, int, int]]],
           charts: dict[int, tuple[str, str]]) -> dict[str, Any]:
    """position_json: rows of (kind, chart id | markdown text, width, height)."""
    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}},
    }
    for row_number, row in enumerate(rows, start=1):
        row_id = f"ROW-{row_number}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for column_number, (kind, content, width, height) in enumerate(row, start=1):
            item_id = f"{kind}-{row_number}-{column_number}"
            position[row_id]["children"].append(item_id)
            meta = {"width": width, "height": height}
            if kind == "CHART":
                uuid, name = charts[content]
                meta.update({"chartId": content, "uuid": uuid, "sliceName": name})
            else:
                meta["code"] = content
            position[item_id] = {"type": kind, "id": item_id, "children": [],
                                 "parents": ["ROOT_ID", "GRID_ID", row_id], "meta": meta}
    return position


def select_filter(filter_id: str, name: str, dataset_id: int, column: str, excluded: list[int]) -> dict[str, Any]:
    return {
        "id": filter_id, "name": name, "filterType": "filter_select", "type": "NATIVE_FILTER", "description": "",
        "targets": [{"datasetId": dataset_id, "column": {"name": column}}],
        "controlValues": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True,
                          "searchAllOptions": False, "inverseSelection": False},
        "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
    }


def time_filter(excluded: list[int]) -> dict[str, Any]:
    return {
        "id": "NATIVE_FILTER-periodo", "name": "Periodo de atención programada", "filterType": "filter_time",
        "type": "NATIVE_FILTER", "description": "Rango de la fecha de atención programada (fecha local de la clínica)",
        "targets": [{}], "controlValues": {"enableEmptyFilter": False},
        "defaultDataMask": {"extraFormData": {"time_range": "No filter"}, "filterState": {"value": "No filter"}},
        "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
    }


NOTE = (
    "#### Cómo leer este tablero\n"
    "* **No es tiempo real**: la capa analítica se actualiza por lotes (cada hora); la tarjeta "
    "*Última carga* indica el momento de los datos.\n"
    "* **Sin datos**: el indicador no tiene denominador en el filtro elegido (por ejemplo, ninguna cita "
    "atendida ni ausente para la tasa de ausentismo).\n"
    "* Periodo = fecha de **atención programada**, en la hora local de cada clínica. La especialidad del "
    "profesional es la que tenía al reservarse la cita."
)


def build(api: Superset) -> list[int]:
    database = api.find("database", "database_name", DATABASE_NAME)
    if database is None:
        raise RuntimeError(f"connection {DATABASE_NAME!r} not found: superset-init must run first")
    appointments = ensure_dataset(api, database["id"], "v_appointment_analytics", METRICS)
    loads = ensure_dataset(api, database["id"], "v_load_status", [
        {"metric_name": "ultima_carga", "verbose_name": "Última carga", "expression": "MAX(completed_at_utc)"}])
    runs = ensure_dataset(api, database["id"], "v_pipeline_operations", [
        {"metric_name": "corridas", "verbose_name": "Corridas", "expression": "COUNT(*)"}])

    dashboard = ensure_dashboard(api, "indicadores-citas", "Indicadores de citas")
    last_load = ensure_chart(api, "Última carga completada", loads, dashboard, "table",
                             table(["clinic_name", "completed_at_utc", "publication_id"], [], filters=[]) |
                             {"query_mode": "raw", "all_columns": ["clinic_name", "completed_at_utc", "publication_id"],
                              "groupby": [], "order_by_cols": [], "timeseries_limit_metric": None})
    by_status = ensure_chart(api, "a. Citas por estado y mes de atención", appointments, dashboard,
                             "echarts_timeseries_bar", {
                                 "x_axis": "scheduled_month", "metrics": ["citas"], "groupby": ["status_label_es"],
                                 "adhoc_filters": NO_FILTER, "row_limit": 10000, "stack": True, "show_legend": True,
                                 "show_value": False, "x_axis_title": "Mes de atención programada",
                                 "x_axis_title_margin": 30, "y_axis_title": "Citas", "y_axis_title_margin": 40,
                                 "y_axis_format": ",d", "x_axis_sort_asc": True, "orientation": "vertical",
                                 "rich_tooltip": True, "truncate_metric": True})
    no_show = ensure_chart(api, "b. Tasa de ausentismo", appointments, dashboard, "big_number_total",
                           big_number("tasa_ausentismo", "ausentes / (atendidas + ausentes)", ".1%"))
    cancellation = ensure_chart(api, "c. Tasa de cancelación", appointments, dashboard, "big_number_total",
                                big_number("tasa_cancelacion", "canceladas / citas reservadas (sin reprogramadas)",
                                           ".1%"))
    lead_time = ensure_chart(api, "d. Anticipación promedio (horas)", appointments, dashboard, "big_number_total",
                             big_number("anticipacion_promedio_horas", "horas entre reserva y atención", ",.1f"))
    indicators = ["citas", "tasa_ausentismo", "tasa_cancelacion", "anticipacion_promedio_horas"]
    by_professional = ensure_chart(api, "Desglose por profesional", appointments, dashboard, "table",
                                   table(["clinic_name", "professional_name", "professional_specialty"], indicators))
    by_service = ensure_chart(api, "Desglose por servicio", appointments, dashboard, "table",
                              table(["clinic_name", "service_name", "service_specialty"], indicators))
    api.call("PUT", f"/api/v1/dashboard/{dashboard}", json={
        "position_json": json.dumps(layout("Indicadores de citas", [
            [("CHART", last_load, 8, 30), ("MARKDOWN", NOTE, 4, 30)],
            [("CHART", no_show, 4, 25), ("CHART", cancellation, 4, 25), ("CHART", lead_time, 4, 25)],
            [("CHART", by_status, 12, 50)],
            [("CHART", by_professional, 6, 60), ("CHART", by_service, 6, 60)],
        ], chart_identities(api))),
        "json_metadata": json.dumps({
            "native_filter_configuration": [
                select_filter("NATIVE_FILTER-clinica", "Clínica", appointments, "clinic_name", [last_load]),
                time_filter([last_load]),
                select_filter("NATIVE_FILTER-profesional", "Profesional", appointments, "professional_name",
                              [last_load]),
                select_filter("NATIVE_FILTER-servicio", "Servicio", appointments, "service_name", [last_load]),
                select_filter("NATIVE_FILTER-especialidad", "Especialidad", appointments, "professional_specialty",
                              [last_load]),
            ],
            "color_scheme": "supersetColors", "refresh_frequency": 0, "timed_refresh_immune_slices": [],
            "cross_filters_enabled": False, "chart_configuration": {}, "global_chart_configuration": {},
            "expanded_slices": {}, "label_colors": {}, "shared_label_colors": [], "default_filters": "{}",
        }),
        "published": True,
    })

    operations = ensure_dashboard(api, "operacion-pipeline", "Operación del pipeline")
    runs_table = ensure_chart(api, "Corridas del pipeline", runs, operations, "table",
                              table([], [], filters=[]) | {
                                  "query_mode": "raw", "groupby": [], "metrics": [], "timeseries_limit_metric": None,
                                  "all_columns": ["finished_at_utc", "run_id", "publication_id", "status", "rows_read",
                                                  "rows_valid", "rows_rejected", "rows_applied"],
                                  "order_by_cols": [json.dumps(["finished_at_utc", False])]})
    api.call("PUT", f"/api/v1/dashboard/{operations}", json={
        "position_json": json.dumps(layout("Operación del pipeline", [[("CHART", runs_table, 12, 60)]],
                                      chart_identities(api))),
        "json_metadata": json.dumps({"native_filter_configuration": [], "refresh_frequency": 0,
                                     "color_scheme": "supersetColors", "default_filters": "{}"}),
        "published": True,
    })
    return [dashboard, operations]


def export(api: Superset, dashboards: list[int], out: Path) -> None:
    content = api.call("GET", "/api/v1/dashboard/export/", params={"q": f"!({','.join(map(str, dashboards))})"})
    if out.exists():
        shutil.rmtree(out)
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        for name in archive.namelist():
            relative = Path(*Path(name).parts[1:])  # drop the dashboard_export_<timestamp>/ folder
            if not relative.parts:
                continue
            target = out / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            text = archive.read(name).decode("utf-8")
            if relative.parts[0] == "databases":
                text = re.sub(r"(?m)^sqlalchemy_uri: .*$", f"sqlalchemy_uri: {URI_PLACEHOLDER}", text)
            target.write_text(text, encoding="utf-8", newline="\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default=os.environ.get("SUPERSET_URL", "http://superset:8088"))
    parser.add_argument("--out", required=True, help="folder that receives the exported YAML")
    args = parser.parse_args()
    connection = json.loads(os.environ.get("AIRFLOW_CONN_SUPERSET_API", "{}"))
    username = os.environ.get("SUPERSET_ADMIN_USERNAME") or connection.get("login")
    password = os.environ.get("SUPERSET_ADMIN_PASSWORD") or connection.get("password")
    api = Superset(args.url, username, password)
    export(api, build(api), Path(args.out))
    print(f"bundle written to {args.out}")


if __name__ == "__main__":
    main()
