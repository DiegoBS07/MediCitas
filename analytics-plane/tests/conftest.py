"""Shared hook of every test of the analytics plane (step 10.5; contract C13).

Each test's C13 markers (``e2``, ``ca``, ``scd2``) and its docstring are recorded as properties of its
JUnit test case (``junit_family = xunit1`` in pytest.ini), so the traceability matrix
(``medicitas_analytics.tools.traceability`` → ``docs/analytics/testing.md``) is generated from the
same report that holds the result, with no second source to keep in sync.
"""

from __future__ import annotations

import inspect

import pytest


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        for marker in item.iter_markers("e2"):
            item.user_properties.append(("e2", str(marker.args[0])))
        for marker in item.iter_markers("ca"):
            item.user_properties.append(("ca", str(marker.args[0])))
        if item.get_closest_marker("scd2") is not None:
            item.user_properties.append(("scd2", "SCD2"))
        function = getattr(item, "function", None)
        doc = inspect.getdoc(function) if function is not None else None
        if doc:
            item.user_properties.append(("doc", " ".join(doc.split())))
