"""Fault injection of contract C12 (decision D10.5)."""

import pytest

from medicitas_analytics.config import ConfigurationError, ExecutionSpace
from medicitas_analytics.infrastructure.faults import (
    ConfiguredFaultInjector,
    FaultInjectionNotAllowed,
    FaultPoint,
    FaultSetting,
    InjectedFault,
    NoOpFaultInjector,
    fault_injector_for,
)


def test_points_are_exactly_those_of_d10_5() -> None:
    assert {point.value for point in FaultPoint} == {
        "extract.after_n_rows", "extract.before_rename", "stage.after_write",
        "publish.after_k_swaps", "publish.before_unlock",
    }


def test_setting_parses_point_and_optional_threshold() -> None:
    assert FaultSetting.parse("extract.after_n_rows:100") == FaultSetting(FaultPoint.EXTRACT_AFTER_N_ROWS, 100)
    assert FaultSetting.parse(" extract.before_rename ") == FaultSetting(FaultPoint.EXTRACT_BEFORE_RENAME, 1)


@pytest.mark.parametrize("value", ["extract.somewhere", "extract.after_n_rows:x", "extract.after_n_rows:0"])
def test_invalid_settings_are_rejected(value: str) -> None:
    with pytest.raises(ValueError):
        FaultSetting.parse(value)


def test_fires_once_the_threshold_is_reached_at_its_point_only() -> None:
    injector = ConfiguredFaultInjector(FaultSetting(FaultPoint.EXTRACT_AFTER_N_ROWS, 3), ExecutionSpace.TEST)

    injector.reached(FaultPoint.EXTRACT_AFTER_N_ROWS, 2)
    injector.reached(FaultPoint.EXTRACT_BEFORE_RENAME, 10)
    with pytest.raises(InjectedFault, match="extract.after_n_rows:3"):
        injector.reached(FaultPoint.EXTRACT_AFTER_N_ROWS, 3)


def test_is_refused_in_the_main_space() -> None:
    setting = FaultSetting(FaultPoint.EXTRACT_BEFORE_RENAME)

    with pytest.raises(FaultInjectionNotAllowed):
        ConfiguredFaultInjector(setting, ExecutionSpace.MAIN)
    with pytest.raises(ConfigurationError):
        fault_injector_for("extract.before_rename", ExecutionSpace.MAIN)


@pytest.mark.parametrize("space", [ExecutionSpace.TEST, ExecutionSpace.PERF])
def test_is_allowed_in_test_spaces(space: ExecutionSpace) -> None:
    assert isinstance(fault_injector_for("publish.after_k_swaps:2", space), ConfiguredFaultInjector)


def test_no_setting_means_no_op() -> None:
    injector = fault_injector_for(None, ExecutionSpace.MAIN)

    assert isinstance(injector, NoOpFaultInjector)
    for point in FaultPoint:
        injector.reached(point, 1_000_000)


def test_invalid_setting_is_a_configuration_error() -> None:
    with pytest.raises(ConfigurationError):
        fault_injector_for("extract.nowhere", ExecutionSpace.TEST)
