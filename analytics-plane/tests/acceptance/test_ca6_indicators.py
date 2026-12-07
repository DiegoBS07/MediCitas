"""CA6: the four indicators of the control set equal the values derived by hand (step 10.4).

The queries are the versioned ``sql/indicators/*.sql`` run by ``run_indicator`` on the Spark Thrift
Server against the ``test`` warehouse, exactly as the job does for any space. Superset reads only
``main`` (C1); that its charts compute the same values as these queries is proven by the Etapa 9
test ``test_superset_metrics_equal_the_versioned_indicator_queries`` (also marked CA6), and the
dashboard refresh after a batch by ``test_a_dag_run_refreshes_the_load_card_and_the_charts``.
"""

from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any

import pytest
from conftest import ControlSetState
from warehouse_support import assert_ok, run_python_job

from medicitas_analytics.domain.indicators import Indicator, IndicatorQuery
from medicitas_analytics.infrastructure.catalog import ThriftSqlRunner
from medicitas_analytics.jobs.run_indicator import DEFAULT_SQL_DIR, run_indicator

pytestmark = [pytest.mark.slow, pytest.mark.ca("CA6"), pytest.mark.e2("E2-9")]

CLINICS = ("control-norte", "control-sur", "control-istmo")
BREAKDOWNS = ("none", "professional", "service")
SQL_DIR = Path(DEFAULT_SQL_DIR)
# Result columns of each SQL file, in the order of the expectation lists.
VALUE_COLUMNS = {
    Indicator.NO_SHOW_RATE: ("ausentes", "denominador", "tasa_ausentismo"),
    Indicator.CANCELLATION_RATE: ("canceladas", "denominador", "tasa_cancelacion"),
    Indicator.AVERAGE_LEAD_TIME: ("citas", "anticipacion_promedio_horas"),
}


def _query(state: ControlSetState, indicator: Indicator, tenant_id: str, period: dict[str, str],
           breakdown: str) -> list[dict[str, Any]]:
    query = IndicatorQuery.parse(tenant_id, period["from"], period["to"], breakdown)
    _, rows = run_indicator(state.config, indicator, query, SQL_DIR)
    return rows


def _same(actual: Any, wanted: Any, tolerance: float) -> bool:
    if wanted is None or actual is None:
        return actual is None and wanted is None
    return math.isclose(float(actual), float(wanted), abs_tol=tolerance)


@pytest.mark.parametrize("breakdown", BREAKDOWNS)
@pytest.mark.parametrize("clinic", CLINICS)
def test_appointments_by_status_and_month_match_the_hand_derivation(
    control_set: ControlSetState, expected: dict[str, Any], clinic: str, breakdown: str,
) -> None:
    """Preparation: the control set published in the test space (3 DAG runs). Expected: indicator a
    (appointments per month and status, "Reprogramada" as its own state) equals indicators.yaml for
    every clinic and breakdown. Requirement: E2-9, CA6."""
    spec = expected["clinics"][clinic]
    rows = _query(control_set, Indicator.APPOINTMENTS_BY_STATUS, spec["tenant_id"], expected["period"], breakdown)

    actual = sorted((row["periodo"], row["desglose"], row["estado"], row["citas"]) for row in rows)
    assert actual == sorted(tuple(item) for item in spec["a"][breakdown])


@pytest.mark.parametrize("indicator", list(VALUE_COLUMNS), ids=lambda item: item.value)
@pytest.mark.parametrize("breakdown", BREAKDOWNS)
@pytest.mark.parametrize("clinic", CLINICS)
def test_rates_and_lead_time_match_the_hand_derivation(
    control_set: ControlSetState, expected: dict[str, Any], clinic: str, breakdown: str, indicator: Indicator,
) -> None:
    """Preparation: the control set published in the test space. Expected: indicators b (no-show
    rate), c (cancellation rate, reschedules out of the denominator) and d (average lead time in
    hours, reschedules excluded) equal indicators.yaml per clinic and breakdown, numerators and
    denominators included; Control Istmo has no outcomes, so b is NULL ("Sin datos").
    Requirement: E2-9, CA6."""
    spec = expected["clinics"][clinic]
    wanted = spec[indicator.value[0]][breakdown]
    rows = _query(control_set, indicator, spec["tenant_id"], expected["period"], breakdown)

    assert sorted(row["desglose"] for row in rows) == sorted(wanted)
    for row in rows:
        values = [row[column] for column in VALUE_COLUMNS[indicator]]
        assert all(_same(value, target, expected["tolerance"]) for value, target in zip(values, wanted[row["desglose"]])), \
            (row["desglose"], values, wanted[row["desglose"]])


def test_an_empty_period_returns_no_data_for_every_indicator(control_set: ControlSetState,
                                                              expected: dict[str, Any]) -> None:
    """Preparation: November 2026 has no scheduled appointment in any clinic. Expected: the four
    queries return no rows (the dashboard shows "Sin datos"). Requirement: E2-9, CA6."""
    for clinic in expected["clinics"].values():
        for indicator in Indicator:
            assert _query(control_set, indicator, clinic["tenant_id"], expected["empty_period"], "none") == []


def test_the_command_line_entry_point_reports_the_null_denominator(control_set: ControlSetState,
                                                                    expected: dict[str, Any]) -> None:
    """The documented command (``python -m medicitas_analytics.jobs.run_indicator``) prints one JSON
    object per row; for Control Istmo the no-show rate is null with a zero denominator."""
    clinic = expected["clinics"]["control-istmo"]
    result = run_python_job("medicitas_analytics.jobs.run_indicator", "--indicator", "b",
                            "--tenant-id", clinic["tenant_id"], "--period-from", expected["period"]["from"],
                            "--period-to", expected["period"]["to"])
    assert_ok(result)
    rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{\"desglose\"")]
    assert rows == [{"desglose": "Todas", "ausentes": 0, "denominador": 0, "tasa_ausentismo": None}]


@pytest.mark.e2("E2-12")
@pytest.mark.parametrize("indicator", list(Indicator))
def test_indicator_queries_read_only_the_partitions_of_the_period(control_set: ControlSetState,
                                                                  expected: dict[str, Any],
                                                                  indicator: Indicator) -> None:
    """Preparation: the control set published in the test space; each indicator query rendered for the
    control period and explained on the Spark Thrift Server. Expected: the scan of fact_appointment
    carries PartitionFilters on scheduled_month (the redundant month predicate of every indicator query), so Spark
    lists only the partitions of the period instead of the whole table. Requirement: E2-12, CA6."""
    clinic = expected["clinics"]["control-norte"]
    query = IndicatorQuery.parse(clinic["tenant_id"], expected["period"]["from"], expected["period"]["to"], "none")
    statement = query.render((SQL_DIR / f"{indicator.value}.sql").read_text("utf-8"),
                             control_set.config.space.warehouse_database)
    with ThriftSqlRunner(control_set.config.require_thrift()) as runner:
        _, rows = runner.query(f"EXPLAIN FORMATTED {statement}")
    plan = "\n".join(str(row[0]) for row in rows)

    # The node details follow the plan tree, one block per node: "(n) Scan parquet <table>" then its fields.
    fact_scan = next(block.strip() for block in plan.split("\n\n")
                     if re.match(r"\(\d+\) Scan parquet \S*fact_appointment", block.strip()))
    partition_filters = next(line for line in fact_scan.splitlines() if line.startswith("PartitionFilters:"))
    assert "scheduled_month" in partition_filters, fact_scan
    assert "CatalogFileIndex" not in fact_scan, fact_scan  # the whole table is never listed
