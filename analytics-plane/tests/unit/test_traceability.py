"""Traceability matrix generator (step 10.5; contract C13)."""

from __future__ import annotations

from pathlib import Path

from medicitas_analytics.tools.traceability import REQUIREMENTS, main, problems, read_pytest, read_vitest

PYTEST_XML = """<?xml version="1.0"?>
<testsuites><testsuite name="pytest" tests="3">
 <testcase classname="tests.acceptance.test_ca6_indicators" name="test_rates[a-none]" file="tests/acceptance/test_ca6_indicators.py" time="1.5">
  <properties><property name="ca" value="CA6"/><property name="e2" value="E2-9"/>
   <property name="doc" value="Preparation: control set. Expected: equal values. Requirement: E2-9."/></properties>
 </testcase>
 <testcase classname="tests.acceptance.test_ca6_indicators" name="test_rates[b-none]" file="tests/acceptance/test_ca6_indicators.py" time="1.0">
  <properties><property name="ca" value="CA6"/><property name="e2" value="E2-9"/></properties>
  <failure message="assert 0.4 == 0.5">trace</failure>
 </testcase>
 <testcase classname="tests.acceptance.test_unmarked" name="test_nothing" file="tests/acceptance/test_unmarked.py" time="0.1"/>
</testsuite></testsuites>"""

VITEST_XML = """<?xml version="1.0"?>
<testsuites><testsuite name="tests/acceptance/authorization.test.ts">
 <testcase classname="tests/acceptance/authorization.test.ts" name="denies other clinics" time="0.2"/>
</testsuite></testsuites>"""


def test_markers_docstrings_and_outcomes_are_read_and_problems_reported(tmp_path: Path) -> None:
    pytest_xml, vitest_xml = tmp_path / "pytest.xml", tmp_path / "vitest.xml"
    pytest_xml.write_text(PYTEST_XML, "utf-8")
    vitest_xml.write_text(VITEST_XML, "utf-8")

    cases, vitest = read_pytest(pytest_xml), read_vitest(vitest_xml)
    assert [case.requirements for case in cases] == [["E2-9", "CA6"], ["E2-9", "CA6"], []]
    assert [case.outcome for case in cases] == ["passed", "failed", "passed"]
    assert vitest[0].requirements == ["CA8"]

    found = problems([*cases, *vitest])
    assert "acceptance test without E2/CA/SCD2: tests/acceptance/test_unmarked.py::test_nothing" in found
    assert any(item.startswith("failed test: tests/acceptance/test_ca6_indicators.py::test_rates[b-none]")
               for item in found)
    missing = {item.removeprefix("requirement without a passing test: ") for item in found if item.startswith("requirement")}
    assert missing == set(REQUIREMENTS) - {"E2-9", "CA6", "CA8"}


def test_the_matrix_is_written_even_when_it_fails(tmp_path: Path) -> None:
    pytest_xml, output = tmp_path / "pytest.xml", tmp_path / "docs" / "testing.md"
    pytest_xml.write_text(PYTEST_XML, "utf-8")

    assert main(["--junit", str(pytest_xml), "--output", str(output)]) == 1
    text = output.read_text("utf-8")
    assert "| `tests/acceptance/test_ca6_indicators.py::test_rates` | control set. | equal values. |" in text
    assert "❌ 1/2 failed: assert 0.4 == 0.5" in text
