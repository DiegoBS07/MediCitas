"""CA3: delivering the same data again changes nothing (step 10.4; decisions D03.3, D05.1; E2-4).

Batch 2 of the control set (with its exact duplicate, its invalid records and every update) is
delivered a second time under a new batch id, through a normal DAG run. The facts and the four
indicators must be identical, byte for byte of their content, before and after.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import psycopg
import pytest
from conftest import CONTROL_BATCHES, FIXTURE_FOLDER, ControlSetState, trigger_and_wait
from control_reads import checksum, facts
from psycopg.rows import dict_row

from medicitas_analytics.domain.indicators import Indicator, IndicatorQuery
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME
from medicitas_analytics.domain.sources import ALL_SOURCES
from medicitas_analytics.jobs.run_indicator import DEFAULT_SQL_DIR, run_indicator

pytestmark = [pytest.mark.slow, pytest.mark.ca("CA3"), pytest.mark.e2("E2-5"), pytest.mark.e2("E2-8"), pytest.mark.e2("E2-4")]

REDELIVERED_ID = "fixture-20261104T000000Z-4"


def _indicators(state: ControlSetState, expected: dict[str, Any]) -> dict[str, Any]:
    results = {}
    for slug, clinic in expected["clinics"].items():
        for indicator in Indicator:
            for breakdown in ("none", "professional", "service"):
                query = IndicatorQuery.parse(clinic["tenant_id"], expected["period"]["from"],
                                             expected["period"]["to"], breakdown)
                results[f"{slug}/{indicator.value}/{breakdown}"] = run_indicator(
                    state.config, indicator, query, Path(DEFAULT_SQL_DIR))[1]
    return results


def _redelivery(state: ControlSetState, source_batch: str) -> str:
    """A copy of ``source_batch`` under a new fixture id (same files; manifest id and window updated)."""
    folder = state.config.lake.space_root / FIXTURE_FOLDER / REDELIVERED_ID
    shutil.rmtree(folder, ignore_errors=True)
    for spec in ALL_SOURCES:
        destination = folder / REDELIVERED_ID / spec.source.value
        shutil.copytree(CONTROL_BATCHES / source_batch / spec.source.value, destination)
        manifest = json.loads((destination / MANIFEST_FILE_NAME).read_text("utf-8"))
        manifest.update({"batch_id": REDELIVERED_ID, "snapshot": "4:4:", "xmin_from": "3", "xmin_to": "4",
                         "created_at_utc": "2026-11-04T00:00:00+00:00",
                         "completed_at_utc": "2026-11-04T00:00:00+00:00"})
        (destination / MANIFEST_FILE_NAME).write_text(json.dumps(manifest, indent=2) + "\n", "utf-8")
    return str(folder)


def test_redelivering_a_batch_with_duplicates_leaves_facts_and_indicators_identical(
    control_set: ControlSetState, expected: dict[str, Any], airflow,  # noqa: ANN001
) -> None:
    """Preparation: the control set published; batch 2 (exact duplicate of a110, ten invalid records,
    five updates) delivered again as a fourth batch through the DAG. Expected: facts and the 36
    indicator results have the same checksums as before; the run inserts and updates nothing (every
    valid record is already applied, a203's older version is stale) and quarantines the invalid
    records again under the new batch. Requirement: E2-4 (repetición sin duplicados), CA3."""
    before_facts, before_indicators = facts(control_set.config), _indicators(control_set, expected)

    run_id = trigger_and_wait(airflow, "redelivery", {
        "mode": "fixture", "env": "test", "fixture_path": _redelivery(control_set, expected["batches"][1])})

    assert checksum(facts(control_set.config)) == checksum(before_facts)
    assert checksum(_indicators(control_set, expected)) == checksum(before_indicators)
    config = control_set.config
    with psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection, \
            connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(f"SELECT * FROM {config.control_schema}.run_metrics WHERE run_id = %s", (run_id,))
        metrics = cursor.fetchone()
    assert (metrics["rows_inserted"], metrics["rows_updated"], metrics["rows_duplicate"], metrics["rows_rejected"]) \
        == (0, 0, 1, 10)
    assert metrics["overlap_rows"] + metrics["rows_stale"] == expected["staging"][expected["batches"][1]]["valid"]
