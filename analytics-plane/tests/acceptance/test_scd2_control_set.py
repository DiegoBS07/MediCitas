"""SCD2 of ``dim_professional`` on the control set (section 5 of the statement; D04.6, D04.7;
step 10.4): the Etapa 6 rules checked end to end, through the DAG and the Thrift Server."""

from __future__ import annotations

from typing import Any

import pytest
from conftest import ControlSetState
from control_reads import facts
from thrift_support import fetch_all, thrift_cursor

pytestmark = [pytest.mark.slow, pytest.mark.scd2, pytest.mark.e2("E2-7")]


def test_a_specialty_change_closes_one_version_and_opens_another(control_set: ControlSetState,
                                                                  expected: dict[str, Any]) -> None:
    """Preparation: Dra. Ana Control moves from Medicina general to Pediatría in batch 2 and batch 3
    repeats the change. Expected: exactly two versions (the first closed at the change instant, the
    second current and open until 9999-12-31); the repetition creates no third version; the other five
    professionals keep one version each. Requirement: §5 (SCD2), E2-7."""
    scd2 = expected["scd2"]
    database = control_set.config.space.warehouse_database
    with thrift_cursor() as cursor:
        versions = fetch_all(cursor, (
            f"SELECT CAST(valid_from_utc AS STRING), CAST(valid_to_utc AS STRING), specialty_name, is_current "
            f"FROM {database}.dim_professional WHERE professional_id = '{scd2['professional_id']}' "
            f"ORDER BY valid_from_utc"))
        others = fetch_all(cursor, (
            f"SELECT professional_id, COUNT(*) FROM {database}.dim_professional "
            f"WHERE professional_id LIKE '9b000000-%' AND professional_id <> '{scd2['professional_id']}' "
            f"GROUP BY professional_id"))

    assert [(start[:19], end[:19], specialty, current) for start, end, specialty, current in versions] == [
        (item["valid_from_utc"], item["valid_to_utc"], item["specialty"], item["is_current"])
        for item in scd2["versions"]]
    assert len(others) == scd2["single_version_professionals"] and all(count == 1 for _, count in others)


def test_each_appointment_keeps_the_specialty_of_its_creation(control_set: ControlSetState,
                                                              expected: dict[str, Any]) -> None:
    """Expected: appointments created before the change (including a105/a106, whose status changed
    later) report Medicina general; those created after it report Pediatría (D04.7: version effective
    at the appointment's creation). Requirement: §5 (SCD2), E2-7."""
    published = facts(control_set.config)
    assert {key: published[key]["professional_specialty"] for key in expected["scd2"]["associations"]} \
        == expected["scd2"]["associations"]
