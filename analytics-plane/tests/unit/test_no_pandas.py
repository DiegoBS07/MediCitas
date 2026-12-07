"""The analytics package never uses pandas (step 5.8; E2-5: transformations in PySpark, no pandas).

Two independent checks: no module of ``medicitas_analytics`` mentions a pandas import or a pandas
bridge of PySpark in its source, and importing every module in a fresh interpreter does not load
pandas.
"""

from __future__ import annotations

import ast
import pkgutil
import subprocess
import sys
from pathlib import Path

import pytest

import medicitas_analytics

pytestmark = pytest.mark.e2("E2-5")

PACKAGE_ROOT = Path(medicitas_analytics.__file__).parent
# PySpark entry points that move data to or from pandas.
PANDAS_BRIDGES = {"toPandas", "pandas_udf", "applyInPandas", "mapInPandas", "PandasUDFType", "pandas_api"}


def _modules() -> list[Path]:
    return sorted(PACKAGE_ROOT.rglob("*.py"))


@pytest.mark.parametrize("path", _modules(), ids=lambda path: str(path.relative_to(PACKAGE_ROOT)))
def test_module_does_not_use_pandas(path: Path) -> None:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported = {alias.name.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.Import)
                for alias in node.names}
    imported |= {node.module.split(".")[0] for node in ast.walk(tree)
                 if isinstance(node, ast.ImportFrom) and node.module}
    names = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    names |= {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}

    assert "pandas" not in imported
    assert not names & PANDAS_BRIDGES


def test_importing_the_whole_package_does_not_load_pandas() -> None:
    modules = [info.name for info in pkgutil.walk_packages([str(PACKAGE_ROOT)], prefix="medicitas_analytics.")]
    script = ("import importlib, sys\n"
              f"for name in {modules!r}:\n"
              "    importlib.import_module(name)\n"
              "print('pandas' in sys.modules)\n")

    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True, timeout=120)

    assert result.stdout.strip() == "False", result.stderr
