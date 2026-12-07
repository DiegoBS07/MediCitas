"""Requirement–test–evidence matrix of the analytics plane (step 10.5; contract C13; D10.6).

    python analytics-plane/etl/src/medicitas_analytics/tools/traceability.py \\
        --junit docs/analytics/evidence/junit/pytest-*.xml \\
        --vitest docs/analytics/evidence/junit/vitest-*.xml \\
        --output docs/analytics/testing.md

Reads the pytest JUnit reports (``junit_family = xunit1``: every test case carries its C13 markers
``e2``/``ca``/``scd2`` and its docstring as properties, recorded by ``tests/conftest.py``) and the
JUnit report of the Stage 1 Vitest suite (CA8 regression), and writes the matrix in English:
requirement → tests → preparation, expected, obtained, evidence.

Standard library only, so it runs on the host, where ``docs/`` is writable. Exits 1 (the matrix is
still written, with the problems listed) when an acceptance test declares no E2/CA/SCD2, when a
required item (E2-1..E2-12, CA1..CA8, SCD2) has no passing test, or when a test failed.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

REQUIREMENTS: dict[str, str] = {
    "E2-1": "Source data: extraction schema with a monotonic version",
    "E2-2": "Gap-free incremental selection; checkpoint after validation",
    "E2-3": "Recoverable raw batches with status; incomplete ones never ready",
    "E2-4": "Initial and incremental load; overlap resolved without duplicates",
    "E2-5": "PySpark transformations: explicit schema, validation, quarantine, deduplication",
    "E2-6": "Airflow DAG: dependencies, retries, parameters, reprocessing, visible failures",
    "E2-7": "Star warehouse, accumulating snapshot, surrogate keys, persistent catalog",
    "E2-8": "Idempotent updates and publication with locking and recovery",
    "E2-9": "Four indicators in Spark SQL and a Superset dashboard",
    "E2-10": "Per-clinic isolation, privacy and restricted accounts",
    "E2-11": "Local execution with a single compose and persistent state",
    "E2-12": "Measured optimization and reproducible performance data",
    "CA1": "Clean installation, restarts and queries from a new session",
    "CA2": "Real walkthrough through the API gateway up to the fact",
    "CA3": "Repeating a batch with duplicates: identical checksums",
    "CA4": "Recovery from failures in extraction, transformation and publication",
    "CA5": "Quarantine with a reason; a stale version does not revert",
    "CA6": "Indicators equal to the independent expected values",
    "CA7": "Isolation with restricted Superset accounts",
    "CA8": "Stage 1 regression (Vitest) and reproduction of the experiment",
    "SCD2": "Professional specialty history (type 2 dimension)",
}
ACCEPTANCE_PATH = "tests/acceptance/"
VITEST_REQUIREMENT = "CA8"
_DOC = re.compile(r"Preparation:\s*(?P<prep>.*?)\s*Expected:\s*(?P<exp>.*?)\s*(?:Requirement:.*)?$", re.S)
_PARAMETERS = re.compile(r"\[.*\]$")


@dataclass
class Case:
    """One executed test case (a parametrized test yields several)."""

    suite_file: Path
    file: str
    name: str
    outcome: str  # passed | failed | error | skipped
    seconds: float
    message: str = ""
    requirements: list[str] = field(default_factory=list)
    doc: str = ""

    @property
    def base_name(self) -> str:
        return _PARAMETERS.sub("", self.name)

    @property
    def is_acceptance(self) -> bool:
        return self.file.replace("\\", "/").startswith(ACCEPTANCE_PATH)


def _outcome(element: ET.Element) -> tuple[str, str]:
    for tag, outcome in (("failure", "failed"), ("error", "error"), ("skipped", "skipped")):
        found = element.find(tag)
        if found is not None:
            return outcome, " ".join((found.get("message") or found.text or "").split())[:200]
    return "passed", ""


def _file_of(element: ET.Element) -> str:
    if element.get("file"):
        return element.get("file", "")
    classname = element.get("classname", "")
    return classname.replace(".", "/") + ".py" if classname else ""


def read_pytest(path: Path) -> list[Case]:
    cases = []
    for element in ET.parse(path).getroot().iter("testcase"):
        outcome, message = _outcome(element)
        properties = [(item.get("name", ""), item.get("value", "")) for item in element.iter("property")]
        requirements = sorted({value for name, value in properties if name in ("e2", "ca", "scd2")}, key=_order)
        doc = next((value for name, value in properties if name == "doc"), "")
        cases.append(Case(path, _file_of(element), element.get("name", ""), outcome,
                          float(element.get("time") or 0), message, requirements, doc))
    return cases


def read_vitest(path: Path) -> list[Case]:
    """Every Vitest case is CA8 evidence (Stage 1 regression: booking, auth, isolation...)."""
    cases = []
    for element in ET.parse(path).getroot().iter("testcase"):
        outcome, message = _outcome(element)
        suite = element.get("classname") or element.get("file") or "vitest"
        cases.append(Case(path, suite, element.get("name", ""), outcome, float(element.get("time") or 0),
                          message, [VITEST_REQUIREMENT]))
    return cases


def _order(requirement: str) -> tuple[int, int]:
    keys = list(REQUIREMENTS)
    return (keys.index(requirement), 0) if requirement in REQUIREMENTS else (len(keys), hash(requirement) % 997)


def _cell(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ").strip() or "—"


def _split_doc(doc: str) -> tuple[str, str]:
    match = _DOC.search(doc)
    if match:
        return match["prep"], match["exp"]
    return "", doc


@dataclass(frozen=True)
class Group:
    """A test function with all its parametrized cases."""

    file: str
    name: str
    cases: tuple[Case, ...]

    @property
    def passed(self) -> int:
        return sum(case.outcome == "passed" for case in self.cases)

    @property
    def obtained(self) -> str:
        total, seconds = len(self.cases), sum(case.seconds for case in self.cases)
        bad = [case for case in self.cases if case.outcome in ("failed", "error")]
        if bad:
            return f"❌ {len(bad)}/{total} failed: {bad[0].message}"
        skipped = sum(case.outcome == "skipped" for case in self.cases)
        if skipped == total:
            return f"⏭️ skipped: {self.cases[0].message}"
        cases = f"{self.passed}/{total} cases passed" if total > 1 else "passed"
        return f"✅ {cases} ({seconds:.1f} s)"


def group(cases: Iterable[Case]) -> list[Group]:
    grouped: dict[tuple[str, str], list[Case]] = defaultdict(list)
    for case in cases:
        grouped[(case.file, case.base_name)].append(case)
    return [Group(file, name, tuple(items)) for (file, name), items in sorted(grouped.items())]


def problems(cases: Sequence[Case]) -> list[str]:
    found = [f"acceptance test without E2/CA/SCD2: {case.file}::{case.name}"
             for case in cases if case.is_acceptance and not case.requirements]
    found += [f"failed test: {case.file}::{case.name} ({case.message})"
              for case in cases if case.outcome in ("failed", "error")]
    covered = {requirement for case in cases if case.outcome == "passed" for requirement in case.requirements}
    found += [f"requirement without a passing test: {requirement}" for requirement in REQUIREMENTS if requirement not in covered]
    return found


def _link(target: Path, output: Path) -> str:
    relative = Path(os.path.relpath(target, output.parent)).as_posix()
    return f"[{target.name}]({relative})"


def render(cases: Sequence[Case], vitest: Sequence[Case], sources: Sequence[Path], vitest_sources: Sequence[Path],
           output: Path, found: Sequence[str]) -> str:
    everything = [*cases, *vitest]
    by_requirement: dict[str, list[Case]] = defaultdict(list)
    for case in everything:
        for requirement in case.requirements:
            by_requirement[requirement].append(case)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "# Traceability matrix: requirement – test – evidence",
        "",
        "> Generated by `analytics-plane/etl/src/medicitas_analytics/tools/traceability.py` on "
        f"{stamp} from the pytest JUnit reports (C13 markers `e2`, `ca`, `scd2` and docstrings) "
        "and the report of the Stage 1 Vitest suite. **Do not edit by hand:** regenerate it with the command "
        "in section 4. The Preparation and Expected columns quote each test's docstring.",
        "",
        "## 1. Coverage summary",
        "",
        "| Requirement | What it requires | Tests | Passed cases | Failed | Skipped |",
        "|---|---|---|---|---|---|",
    ]
    for requirement, label in REQUIREMENTS.items():
        items = by_requirement.get(requirement, [])
        counts = {outcome: sum(case.outcome == outcome for case in items) for outcome in ("passed", "skipped")}
        failed = sum(case.outcome in ("failed", "error") for case in items)
        lines.append(f"| [{requirement}](#{requirement.lower()}) | {label} | {len(group(items))} | "
                     f"{counts['passed']} | {failed} | {counts['skipped']} |")
    total = {outcome: sum(case.outcome == outcome for case in everything) for outcome in ("passed", "skipped")}
    lines += ["", f"Total: {len(everything)} cases ({len(cases)} pytest, {len(vitest)} Vitest); "
                  f"{total['passed']} passed, {total['skipped']} skipped, "
                  f"{sum(case.outcome in ('failed', 'error') for case in everything)} failed.", ""]
    lines += ["## 2. Problems", ""]
    lines += [f"- {item}" for item in found] if found else ["None: every test declares its requirement, "
                                                            "every test passed and every requirement has evidence."]
    lines += ["", "## 3. Details per requirement", ""]
    for requirement, label in REQUIREMENTS.items():
        lines += [f"### {requirement}", "", f"**{label}.**", ""]
        items = by_requirement.get(requirement, [])
        if requirement == VITEST_REQUIREMENT and vitest:
            lines += _vitest_section(vitest, output)
            items = [case for case in items if case not in vitest]
            if items:
                lines += ["pytest tests that also contribute to this criterion:", ""]
        if not items:
            if requirement != VITEST_REQUIREMENT or not vitest:
                lines += ["No tests.", ""]
            continue
        lines += ["| Test | Preparation | Expected | Obtained | Evidence |", "|---|---|---|---|---|"]
        for entry in group(items):
            preparation, expectation = _split_doc(entry.cases[0].doc)
            lines.append(f"| `{entry.file}::{entry.name}` | {_cell(preparation)} | {_cell(expectation)} | "
                         f"{_cell(entry.obtained)} | {_link(entry.cases[0].suite_file, output)} |")
        lines.append("")
    lines += ["## 4. How to regenerate", "", "```powershell",
              "docker compose run --rm -v ./docs/analytics/evidence:/evidence analytics-tests "
              "pytest --junitxml=/evidence/junit/pytest-all.xml",
              "python analytics-plane/etl/src/medicitas_analytics/tools/traceability.py"
              + " --junit " + " ".join(Path(os.path.relpath(path)).as_posix() for path in sources)
              + "".join(f" --vitest {Path(os.path.relpath(path)).as_posix()}" if index == 0 else
                        f" {Path(os.path.relpath(path)).as_posix()}" for index, path in enumerate(vitest_sources))
              + f" --output {Path(os.path.relpath(output)).as_posix()}",
              "```", ""]
    return "\n".join(lines)


def _vitest_section(vitest: Sequence[Case], output: Path) -> list[str]:
    suites: dict[str, list[Case]] = defaultdict(list)
    for case in vitest:
        suites[case.file].append(case)
    reports = ", ".join(sorted({_link(case.suite_file, output) for case in vitest}))
    lines = ["Stage 1 Vitest suite (`npm test`: unit and integration projects, against the full stack); "
             f"evidence: {reports}.", "",
             "| Test file | Cases | Passed | Failed | Skipped |", "|---|---|---|---|---|"]
    for suite, items in sorted(suites.items()):
        lines.append(f"| `{suite}` | {len(items)} | {sum(c.outcome == 'passed' for c in items)} | "
                     f"{sum(c.outcome in ('failed', 'error') for c in items)} | "
                     f"{sum(c.outcome == 'skipped' for c in items)} |")
    return [*lines, "", "The reproduction of the optimization experiment (second part of CA8) is recorded in "
                       "the performance report (`docs/analytics/performance-report.md`).", ""]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--junit", nargs="+", required=True, type=Path, help="pytest JUnit reports (xunit1)")
    parser.add_argument("--vitest", nargs="*", type=Path, default=[], help="JUnit reports of the Stage 1 Vitest suite")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    cases = [case for path in args.junit for case in read_pytest(path)]
    vitest = [case for path in args.vitest for case in read_vitest(path)]
    found = problems([*cases, *vitest])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(render(cases, vitest, args.junit, args.vitest, args.output, found), encoding="utf-8")
    for item in found:
        print(f"traceability: {item}", file=sys.stderr)
    print(f"traceability: {len(cases) + len(vitest)} cases, {len(found)} problems -> {args.output}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
