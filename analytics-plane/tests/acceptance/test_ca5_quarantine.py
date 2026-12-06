"""CA5: invalid records go to quarantine with the expected reasons, a stale version never reverts a
fact, and every batch reconciles (step 10.4; contract C9, decision D03.3; E2-4, E2-5)."""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from conftest import ControlSetState
from control_reads import APPOINTMENT_PREFIX, facts, quarantine, suffix
from psycopg import sql
from psycopg.rows import dict_row

pytestmark = [pytest.mark.slow, pytest.mark.ca("CA5"), pytest.mark.e2("E2-5")]


def _run_metrics(state: ControlSetState, run_id: str) -> dict[str, Any]:
    config = state.config
    with psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection, \
            connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(
            sql.Identifier(config.control_schema, "run_metrics")), (run_id,))
        row = cursor.fetchone()
    assert row is not None, run_id
    return row


def test_each_invalid_record_is_quarantined_with_its_rule(control_set: ControlSetState,
                                                         expected: dict[str, Any]) -> None:
    """Preparation: batch 2 carries ten invalid appointments, each breaking exactly one rule R01–R10;
    batch 3 resends an older version of a106. Expected: quarantine_records holds exactly those
    records with their rule and reason (R11 STALE_VERSION from the fact build). Requirement: E2-5, CA5."""
    for batch_id, wanted in expected["quarantine"].items():
        found: dict[str, tuple[list[str], list[str]]] = {}
        for raw, rules, reasons in quarantine(control_set.config, batch_id):
            matches = [key for key in wanted if f"{APPOINTMENT_PREFIX}{key}" in raw]
            assert len(matches) == 1, raw
            found[matches[0]] = (rules, reasons)
        assert found == {key: ([rule], [reason]) for key, (rule, reason) in wanted.items()}, batch_id
    assert quarantine(control_set.config, expected["batches"][0]) == []


def test_a_stale_version_never_reverts_the_fact(control_set: ControlSetState, expected: dict[str, Any]) -> None:
    """Preparation: a106 was cancelled (version 2) in batch 2; batch 3 resends its version 1 (booked).
    Expected: the fact stays cancelled with applied_version 2, and every fact has the final status
    derived by hand. Requirement: E2-5 (versión atrasada), CA5."""
    published = facts(control_set.config)

    assert published["106"]["status_code"] == "cancelled" and published["106"]["applied_version"] == 2
    assert {key: row["status_code"] for key, row in published.items()} == expected["final_status"]


def test_the_reschedule_chain_is_linked_in_both_directions(control_set: ControlSetState,
                                                           expected: dict[str, Any]) -> None:
    published = facts(control_set.config)
    links = {key: [suffix(published[key]["rescheduled_from_appointment_id"]),
                   suffix(published[key]["rescheduled_to_appointment_id"])] for key in expected["reschedules"]}
    assert links == expected["reschedules"]


@pytest.mark.e2("E2-4")
def test_every_batch_reconciles_its_counts(control_set: ControlSetState, expected: dict[str, Any]) -> None:
    """Preparation: the three runs of the control set. Expected: run_metrics of each run records the
    appointment counts derived by hand (read = valid + rejected + duplicate + deferred + out of scope)
    and the fact outcomes of the reconciliation by version (inserted, updated, already applied as
    overlap, stale). Requirement: E2-4 (repetición sin duplicados), E2-5, CA5."""
    for batch_id, run_id in control_set.runs.items():
        metrics = _run_metrics(control_set, run_id)
        staging, outcome = expected["staging"][batch_id], expected["facts"][batch_id]
        assert metrics["status"] == "SUCCESS" and metrics["batch_ids"] == [batch_id]
        assert {key: metrics[f"rows_{key}"] for key in staging} == staging, batch_id
        assert (metrics["rows_inserted"], metrics["rows_updated"], metrics["overlap_rows"], metrics["rows_stale"]) \
            == (outcome["inserted"], outcome["updated"], outcome["already_applied"], outcome["stale"]), batch_id
