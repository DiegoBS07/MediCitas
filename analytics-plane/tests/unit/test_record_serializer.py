"""Explicit raw serialization of OLTP values (step 4.4.4, decision D02.3)."""

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from medicitas_analytics.infrastructure.oltp import JsonRecordSerializer

SERIALIZER = JsonRecordSerializer()


def test_uuid_timestamptz_and_xid8_keep_their_textual_form() -> None:
    record = {
        "appointment_id": UUID("1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed"),
        "starts_at": datetime(2026, 12, 5, 15, 30, tzinfo=timezone.utc),
        "created_at": datetime(2026, 12, 5, 9, 0, 0, 123456, tzinfo=timezone(timedelta(hours=-6))),
        "change_xid": "48213",
        "version": 3,
        "cancelled_at": None,
    }

    line = SERIALIZER.serialize(record)

    assert json.loads(line) == {
        "appointment_id": "1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed",
        "starts_at": "2026-12-05T15:30:00+00:00",
        "created_at": "2026-12-05T09:00:00.123456-06:00",
        "change_xid": "48213",
        "version": 3,
        "cancelled_at": None,
    }


def test_fields_keep_the_contract_order_and_one_line() -> None:
    line = SERIALIZER.serialize({"b": 1, "a": "x\ny"})

    assert line == '{"b":1,"a":"x\\ny"}'
    assert "\n" not in line


def test_non_ascii_text_is_written_as_is() -> None:
    assert SERIALIZER.serialize({"name": "Clínica Ñandú"}) == '{"name":"Clínica Ñandú"}'


def test_dates_use_iso_format() -> None:
    assert SERIALIZER.serialize({"d": date(2026, 1, 2)}) == '{"d":"2026-01-02"}'


def test_naive_timestamps_are_rejected() -> None:
    with pytest.raises(TypeError, match="naive datetime"):
        SERIALIZER.serialize({"starts_at": datetime(2026, 12, 5, 15, 30)})


def test_types_without_explicit_serialization_are_rejected() -> None:
    with pytest.raises(TypeError, match="Decimal"):
        SERIALIZER.serialize({"amount": Decimal("1.5")})
