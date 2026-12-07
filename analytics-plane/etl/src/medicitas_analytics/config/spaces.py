"""Execution spaces of the analytics plane (contract C1).

Each space is fully isolated: its own lake root, Hive Metastore databases and control schema.
``main`` is the only one fed by the real OLTP and read by Superset; fault injection is refused there.
"""

from __future__ import annotations

from enum import Enum


class ExecutionSpace(str, Enum):
    MAIN = "main"
    TEST = "test"
    PERF = "perf"

    @classmethod
    def parse(cls, value: str) -> ExecutionSpace:
        try:
            return cls(value.strip().lower())
        except ValueError:
            allowed = ", ".join(space.value for space in cls)
            raise ValueError(f"unknown execution space {value!r} (expected one of: {allowed})") from None

    @property
    def _suffix(self) -> str:
        return "" if self is ExecutionSpace.MAIN else f"_{self.value}"

    @property
    def control_schema(self) -> str:
        return f"control{self._suffix}"

    @property
    def warehouse_database(self) -> str:
        return f"medicitas_dw{self._suffix}"

    @property
    def staging_database(self) -> str:
        return f"medicitas_stage{self._suffix}"

    @property
    def meta_database(self) -> str:
        return f"medicitas_meta{self._suffix}"

    @property
    def allows_fault_injection(self) -> bool:
        return self is not ExecutionSpace.MAIN
