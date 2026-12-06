"""The four indicators of section 6.8 and the strict validation of their parameters (step 9.1;
decisions D08.1, D08.2; E2-9).

The SQL lives in ``analytics-plane/sql/indicators/`` with markers. Every marker is replaced only by a
value that passed a strict format check (UUID, ``YYYY-MM-DD`` dates in order, a whitelisted breakdown
mapped to a fixed column) and is then quoted, so no input can change the shape of the query. The
warehouse database comes from the execution space, never from the caller.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from enum import Enum

from medicitas_analytics.domain.errors import DataError

_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MARKER = re.compile(r":(warehouse|tenant_id|period_from|period_to|breakdown)\b")


class IndicatorParameterError(DataError):
    """An indicator parameter is malformed or not allowed."""


class Indicator(str, Enum):
    APPOINTMENTS_BY_STATUS = "a_citas_por_estado"
    NO_SHOW_RATE = "b_tasa_ausentismo"
    CANCELLATION_RATE = "c_tasa_cancelacion"
    AVERAGE_LEAD_TIME = "d_anticipacion_promedio"

    @classmethod
    def parse(cls, value: str) -> Indicator:
        """Accepts the file name or its letter (``a``..``d``)."""
        for indicator in cls:
            if value in (indicator.value, indicator.value[0]):
                return indicator
        raise IndicatorParameterError(f"unknown indicator {value!r}")


# Whitelist: breakdown → the only SQL expression it can become.
BREAKDOWNS: dict[str, str] = {
    "none": "'Todas'",
    "professional": "professional_name",
    "service": "service_name",
}


@dataclass(frozen=True)
class IndicatorQuery:
    tenant_id: str
    period_from: date
    period_to: date
    breakdown: str = "none"

    @classmethod
    def parse(cls, tenant_id: str, period_from: str, period_to: str, breakdown: str = "none") -> IndicatorQuery:
        if not _UUID.match(tenant_id or ""):
            raise IndicatorParameterError(f"tenant_id must be a lowercase UUID, got {tenant_id!r}")
        dates = []
        for name, value in (("period_from", period_from), ("period_to", period_to)):
            if not _DATE.match(value or ""):
                raise IndicatorParameterError(f"{name} must be YYYY-MM-DD, got {value!r}")
            try:
                dates.append(date.fromisoformat(value))
            except ValueError:
                raise IndicatorParameterError(f"{name} is not a calendar date: {value!r}") from None
        if dates[0] > dates[1]:
            raise IndicatorParameterError("period_from is after period_to")
        if breakdown not in BREAKDOWNS:
            raise IndicatorParameterError(f"breakdown must be one of {sorted(BREAKDOWNS)}, got {breakdown!r}")
        return cls(tenant_id, dates[0], dates[1], breakdown)

    def render(self, template: str, warehouse: str) -> str:
        """The executable SQL: every marker replaced by its validated, quoted value."""
        if not re.fullmatch(r"medicitas_dw(_test|_perf)?", warehouse):
            raise IndicatorParameterError(f"unexpected warehouse database {warehouse!r}")
        values = {
            "warehouse": warehouse,
            "tenant_id": f"'{self.tenant_id}'",
            "period_from": f"DATE '{self.period_from.isoformat()}'",
            "period_to": f"DATE '{self.period_to.isoformat()}'",
            "breakdown": BREAKDOWNS[self.breakdown],
        }
        lines = [line for line in template.splitlines() if not line.lstrip().startswith("--")]
        return _MARKER.sub(lambda match: values[match.group(1)], "\n".join(lines)).strip().rstrip(";")
