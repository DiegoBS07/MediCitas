"""Explicit JSON serialization of OLTP rows for the raw zone (decisions D02.3 and D02.4).

The extractor only serializes: no value is cleaned, cast or reformatted beyond the textual form
of its type. UUID → canonical text; ``timestamptz`` → ISO-8601 with offset (the session runs in
UTC, so the offset is ``+00:00``); ``xid8`` arrives as text from the driver and stays text. Any
other non-JSON type is an error instead of a silent ``str()``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import date, datetime
from typing import Any
from uuid import UUID


class JsonRecordSerializer:
    def serialize(self, record: Mapping[str, Any]) -> str:
        """One JSON Lines record (no trailing newline), fields in contract order."""
        return json.dumps(record, default=self._encode, ensure_ascii=False, separators=(",", ":"),
                          allow_nan=False)

    @staticmethod
    def _encode(value: Any) -> str:
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, datetime):
            if value.tzinfo is None:
                raise TypeError("naive datetime: every extracted timestamp must carry its offset")
            return value.isoformat()
        if isinstance(value, date):
            return value.isoformat()
        raise TypeError(f"type {type(value).__name__} has no explicit raw serialization")
