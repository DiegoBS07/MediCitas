"""Column expressions that type raw strings and derive local dates (steps 5.1 and 5.3; D03.5).

Every function returns a Spark ``Column`` and is evaluated by Spark on all rows at once: no Python
code runs per record. A value that cannot be converted becomes NULL here; the quality rules (C9)
compare the raw value with the converted one to turn that NULL into a rejection with a reason.

Instants: ISO-8601 with an explicit offset (``Z`` or ``±hh:mm``), as the extractor serializes them
(C4). The session time zone is UTC (``spark.sql.session.timeZone``), so the parsed ``TimestampType``
is the UTC instant; local values are derived with the clinic's IANA zone.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from medicitas_analytics.domain.schemas import FieldKind

# The offset is mandatory: a local time without it is not an instant (rule R04). Up to six
# fraction digits: the microsecond precision of PostgreSQL timestamptz and of Spark timestamps.
ISO_INSTANT_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"
INSTANT_FORMAT = "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX"
UUID_PATTERN = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
INTEGER_PATTERN = r"^-?\d{1,18}$"

DATE_KEY_FORMAT = "yyyyMMdd"
MONTH_FORMAT = "yyyy-MM"


def parse_instant(raw: Column) -> Column:
    """UTC instant of an ISO-8601 string with offset; NULL if the text is not one (or is NULL)."""
    return F.when(raw.rlike(ISO_INSTANT_PATTERN), F.to_timestamp(raw, INSTANT_FORMAT))


def parse_integer(raw: Column, kind: FieldKind) -> Column:
    """Whole number of up to 18 digits; NULL otherwise (``"1.5"``, ``"abc"``, overflow)."""
    return F.when(raw.rlike(INTEGER_PATTERN), raw.cast(kind.spark_type))


def typed(raw: Column, kind: FieldKind) -> Column:
    """The staged value of a raw string field."""
    if kind is FieldKind.INSTANT:
        return parse_instant(raw)
    if kind in (FieldKind.BIGINT, FieldKind.INTEGER):
        return parse_integer(raw, kind)
    return raw


def is_uuid(raw: Column) -> Column:
    return raw.rlike(UUID_PATTERN)


def local_timestamp(instant: Column, timezone: Column) -> Column:
    """Wall-clock time of ``instant`` in the IANA ``timezone`` (D03.5)."""
    return F.from_utc_timestamp(instant, timezone)


def local_date_key(instant: Column, timezone: Column) -> Column:
    """``yyyymmdd`` of the local date (``dim_date.date_key``); NULL if the instant is NULL."""
    return F.date_format(local_timestamp(instant, timezone), DATE_KEY_FORMAT).cast("int")


def local_month(instant: Column, timezone: Column) -> Column:
    """``yyyy-MM`` of the local date: the fact partition (D04.4)."""
    return F.date_format(local_timestamp(instant, timezone), MONTH_FORMAT)
