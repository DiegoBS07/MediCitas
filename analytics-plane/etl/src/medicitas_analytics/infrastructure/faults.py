"""Deterministic fault injection for the recovery tests (contract C12, decision D10.5).

Production code depends only on the ``FaultInjector`` protocol and calls ``reached(point, count)``
at each failure point; the default ``NoOpFaultInjector`` does nothing. ``ConfiguredFaultInjector``
raises ``InjectedFault`` once the configured point has been reached ``threshold`` times, and can
only be built outside the ``main`` space.

Setting syntax (``fault_point`` DAG parameter, ``--fault-point`` or ``MEDICITAS_FAULT_POINT``):
``<point>[:<n>]``, e.g. ``extract.after_n_rows:100``; ``n`` defaults to 1 (developers' decision,
Etapa 4).
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Protocol

from medicitas_analytics.config.settings import ConfigurationError
from medicitas_analytics.config.spaces import ExecutionSpace


class FaultPoint(str, Enum):
    EXTRACT_AFTER_N_ROWS = "extract.after_n_rows"
    EXTRACT_BEFORE_RENAME = "extract.before_rename"
    STAGE_AFTER_WRITE = "stage.after_write"
    PUBLISH_AFTER_K_SWAPS = "publish.after_k_swaps"
    PUBLISH_BEFORE_UNLOCK = "publish.before_unlock"


class InjectedFault(RuntimeError):
    """Raised at a configured failure point; simulates a crash at that exact step."""


class FaultInjectionNotAllowed(ConfigurationError):
    """Fault injection was requested in the ``main`` execution space."""


class FaultInjector(Protocol):
    def reached(self, point: FaultPoint, count: int = 1) -> None:
        """Called when execution reaches ``point`` for the ``count``-th time (rows, swaps, ...)."""


class NoOpFaultInjector:
    """Default injector: production behaviour, never fails."""

    def reached(self, point: FaultPoint, count: int = 1) -> None:
        return None


@dataclass(frozen=True)
class FaultSetting:
    point: FaultPoint
    threshold: int = 1

    @classmethod
    def parse(cls, value: str) -> FaultSetting:
        name, _, raw_threshold = value.strip().partition(":")
        try:
            point = FaultPoint(name)
        except ValueError:
            allowed = ", ".join(point.value for point in FaultPoint)
            raise ValueError(f"unknown fault point {name!r} (expected one of: {allowed})") from None
        try:
            threshold = int(raw_threshold) if raw_threshold else 1
        except ValueError:
            raise ValueError(f"invalid fault threshold {raw_threshold!r} in {value!r}") from None
        if threshold < 1:
            raise ValueError(f"fault threshold must be >= 1 in {value!r}")
        return cls(point, threshold)

    def __str__(self) -> str:
        return f"{self.point.value}:{self.threshold}"


class ConfiguredFaultInjector:
    def __init__(self, setting: FaultSetting, space: ExecutionSpace) -> None:
        if not space.allows_fault_injection:
            raise FaultInjectionNotAllowed(f"fault injection ({setting}) is not allowed in the {space.value} space")
        self._setting = setting

    @property
    def setting(self) -> FaultSetting:
        return self._setting

    def reached(self, point: FaultPoint, count: int = 1) -> None:
        if point is self._setting.point and count >= self._setting.threshold:
            raise InjectedFault(f"injected fault at {self._setting}")


def fault_injector_for(value: str | None, space: ExecutionSpace) -> FaultInjector:
    """Factory used by the job entry points: no setting → no-op injector."""
    if not value:
        return NoOpFaultInjector()
    try:
        setting = FaultSetting.parse(value)
    except ValueError as error:
        raise ConfigurationError(str(error)) from None
    return ConfiguredFaultInjector(setting, space)
