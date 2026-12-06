"""Structural checks of the analytics package and of the test configuration (Etapa 2)."""

import importlib

import pytest

import medicitas_analytics

# Layers of decision D03.7; the DAG and the jobs depend on this layout.
LAYERS = ("config", "domain", "application", "infrastructure", "jobs", "generators")

# Markers of contract C13, read by the traceability matrix generator (Etapa 10).
C13_MARKERS = ("e2", "ca", "scd2", "slow")


@pytest.mark.parametrize("layer", LAYERS)
def test_every_layer_is_an_importable_package(layer: str) -> None:
    module = importlib.import_module(f"medicitas_analytics.{layer}")

    assert module.__name__ == f"medicitas_analytics.{layer}"


def test_installed_package_exposes_its_version() -> None:
    assert medicitas_analytics.__version__


def test_c13_markers_are_registered(pytestconfig: pytest.Config) -> None:
    registered = {line.split(":", 1)[0].split("(", 1)[0].strip() for line in pytestconfig.getini("markers")}

    assert set(C13_MARKERS) <= registered
