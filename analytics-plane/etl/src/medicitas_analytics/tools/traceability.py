"""Requirement–test–evidence matrix of the analytics plane (step 10.5; contract C13; D10.6).

    python analytics-plane/etl/src/medicitas_analytics/tools/traceability.py \\
        --junit docs/analytics/evidence/junit/pytest-*.xml \\
        --vitest docs/analytics/evidence/junit/vitest-*.xml \\
        --output docs/analytics/testing.md

Reads the pytest JUnit reports (``junit_family = xunit1``: every test case carries its C13 markers
``e2``/``ca``/``scd2`` and its docstring as properties, recorded by ``tests/conftest.py``) and the
JUnit report of the Etapa 1 Vitest suite (CA8 regression), and writes the matrix in Spanish:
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
    "E2-1": "Datos de origen: esquema de extracción con versión monotónica",
    "E2-2": "Selección incremental sin huecos; checkpoint tras validar",
    "E2-3": "Lotes crudos recuperables con estado; incompletos no listos",
    "E2-4": "Carga inicial e incremental; solape resuelto sin duplicar",
    "E2-5": "Transformaciones PySpark: esquema explícito, validación, cuarentena, deduplicación",
    "E2-6": "DAG de Airflow: dependencias, reintentos, parámetros, reproceso, fallas visibles",
    "E2-7": "Warehouse en estrella, snapshot acumulativo, claves sustitutas, catálogo persistente",
    "E2-8": "Actualizaciones idempotentes y publicación con bloqueo y recuperación",
    "E2-9": "Cuatro indicadores en Spark SQL y dashboard de Superset",
    "E2-10": "Aislamiento por clínica, privacidad y cuentas restringidas",
    "E2-11": "Ejecución local con un solo compose y estado persistente",
    "E2-12": "Optimización medida y datos de rendimiento reproducibles",
    "CA1": "Instalación limpia, reinicios y consultas desde sesión nueva",
    "CA2": "Recorrido real por el API gateway hasta el hecho",
    "CA3": "Repetición de un lote con duplicados: checksums iguales",
    "CA4": "Recuperación ante fallas en extracción, transformación y publicación",
    "CA5": "Cuarentena con motivo; versión atrasada no revierte",
    "CA6": "Indicadores iguales al esperado independiente",
    "CA7": "Aislamiento con cuentas restringidas de Superset",
    "CA8": "Regresión de la Etapa 1 (Vitest) y reproducción del experimento",
    "SCD2": "Historia de especialidad del profesional (dimensión tipo 2)",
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
    """Every Vitest case is CA8 evidence (Etapa 1 regression: booking, auth, isolation...)."""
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
            return f"❌ {len(bad)}/{total} fallidas: {bad[0].message}"
        skipped = sum(case.outcome == "skipped" for case in self.cases)
        if skipped == total:
            return f"⏭️ omitida: {self.cases[0].message}"
        cases = f"{self.passed}/{total} casos aprobados" if total > 1 else "aprobada"
        return f"✅ {cases} ({seconds:.1f} s)"


def group(cases: Iterable[Case]) -> list[Group]:
    grouped: dict[tuple[str, str], list[Case]] = defaultdict(list)
    for case in cases:
        grouped[(case.file, case.base_name)].append(case)
    return [Group(file, name, tuple(items)) for (file, name), items in sorted(grouped.items())]


def problems(cases: Sequence[Case]) -> list[str]:
    found = [f"prueba de aceptación sin E2/CA/SCD2: {case.file}::{case.name}"
             for case in cases if case.is_acceptance and not case.requirements]
    found += [f"prueba fallida: {case.file}::{case.name} ({case.message})"
              for case in cases if case.outcome in ("failed", "error")]
    covered = {requirement for case in cases if case.outcome == "passed" for requirement in case.requirements}
    found += [f"requisito sin prueba aprobada: {requirement}" for requirement in REQUIREMENTS if requirement not in covered]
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
        "# Matriz de trazabilidad: requisito – prueba – evidencia",
        "",
        "> Generada por `analytics-plane/etl/src/medicitas_analytics/tools/traceability.py` el "
        f"{stamp} a partir de los reportes JUnit de pytest (marcadores C13 `e2`, `ca`, `scd2` y docstrings) "
        "y del reporte de la suite Vitest de la Etapa 1. **No editar a mano:** se regenera con el comando "
        "de la sección 4. Las columnas Preparación y Esperado citan textualmente el docstring de cada prueba, "
        "escrito en inglés como el resto del código.",
        "",
        "## 1. Resumen de cobertura",
        "",
        "| Requisito | Qué exige | Pruebas | Casos aprobados | Fallidos | Omitidos |",
        "|---|---|---|---|---|---|",
    ]
    for requirement, label in REQUIREMENTS.items():
        items = by_requirement.get(requirement, [])
        counts = {outcome: sum(case.outcome == outcome for case in items) for outcome in ("passed", "skipped")}
        failed = sum(case.outcome in ("failed", "error") for case in items)
        lines.append(f"| [{requirement}](#{requirement.lower()}) | {label} | {len(group(items))} | "
                     f"{counts['passed']} | {failed} | {counts['skipped']} |")
    total = {outcome: sum(case.outcome == outcome for case in everything) for outcome in ("passed", "skipped")}
    lines += ["", f"Total: {len(everything)} casos ({len(cases)} pytest, {len(vitest)} Vitest); "
                  f"{total['passed']} aprobados, {total['skipped']} omitidos, "
                  f"{sum(case.outcome in ('failed', 'error') for case in everything)} fallidos.", ""]
    lines += ["## 2. Problemas", ""]
    lines += [f"- {item}" for item in found] if found else ["Ninguno: todas las pruebas declaran su requisito, "
                                                            "todas aprobaron y cada requisito tiene evidencia."]
    lines += ["", "## 3. Detalle por requisito", ""]
    for requirement, label in REQUIREMENTS.items():
        lines += [f"### {requirement}", "", f"**{label}.**", ""]
        items = by_requirement.get(requirement, [])
        if requirement == VITEST_REQUIREMENT and vitest:
            lines += _vitest_section(vitest, output)
            items = [case for case in items if case not in vitest]
            if items:
                lines += ["Pruebas de pytest que también aportan a este criterio:", ""]
        if not items:
            if requirement != VITEST_REQUIREMENT or not vitest:
                lines += ["Sin pruebas.", ""]
            continue
        lines += ["| Prueba | Preparación | Esperado | Obtenido | Evidencia |", "|---|---|---|---|---|"]
        for entry in group(items):
            preparation, expectation = _split_doc(entry.cases[0].doc)
            lines.append(f"| `{entry.file}::{entry.name}` | {_cell(preparation)} | {_cell(expectation)} | "
                         f"{_cell(entry.obtained)} | {_link(entry.cases[0].suite_file, output)} |")
        lines.append("")
    lines += ["## 4. Cómo se regenera", "", "```powershell",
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
    lines = ["Suite Vitest de la Etapa 1 (`npm test`: proyectos unit e integration, contra la pila completa); "
             f"evidencia: {reports}.", "",
             "| Archivo de pruebas | Casos | Aprobados | Fallidos | Omitidos |", "|---|---|---|---|---|"]
    for suite, items in sorted(suites.items()):
        lines.append(f"| `{suite}` | {len(items)} | {sum(c.outcome == 'passed' for c in items)} | "
                     f"{sum(c.outcome in ('failed', 'error') for c in items)} | "
                     f"{sum(c.outcome == 'skipped' for c in items)} |")
    return [*lines, "", "La reproducción del experimento de optimización (segunda parte de CA8) se registra en "
                       "el informe de rendimiento (`docs/analytics/performance-report.md`).", ""]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--junit", nargs="+", required=True, type=Path, help="pytest JUnit reports (xunit1)")
    parser.add_argument("--vitest", nargs="*", type=Path, default=[], help="JUnit reports of the Etapa 1 Vitest suite")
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
