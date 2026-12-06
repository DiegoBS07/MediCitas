"""Small DataFrame helpers shared by the dimension and fact builders (Etapa 6).

A publication applies several staged batches at once, in extraction order. ``with_batch_order``
turns each row's ``batch_id`` into that position, so "the latest observation" is decided by Spark
with a window (``latest_first``) and never by Python code over rows.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

BATCH_ORDER_COLUMN = "_batch_order"


def conform(frame: DataFrame, schema: StructType) -> DataFrame:
    """Exactly the columns of ``schema``, in its order and with its types."""
    return frame.select(*(F.col(field.name).cast(field.dataType).alias(field.name) for field in schema.fields))


def utc_timestamp(instant: datetime) -> Column:
    """A timestamp literal of an aware ``datetime``, cast by Spark from UTC text (session time zone
    UTC), so it never depends on the JVM default time zone."""
    if instant.tzinfo is None:
        raise ValueError("the instant must be timezone-aware")
    return F.lit(instant.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")).cast("timestamp")


def with_batch_order(frame: DataFrame, batch_ids: Sequence[str]) -> DataFrame:
    """Adds the extraction position (1 = oldest) of each row's ``batch_id``."""
    if not batch_ids:
        raise ValueError("at least one batch is required")
    positions = F.create_map(*chain.from_iterable((F.lit(batch_id), F.lit(position))
                                                  for position, batch_id in enumerate(batch_ids, start=1)))
    return frame.withColumn(BATCH_ORDER_COLUMN, positions[F.col("batch_id")])


def latest_first(keys: Sequence[str], versioned: bool) -> Column:
    """``row_number()`` per business key: 1 = highest version, then the most recent batch."""
    order = [F.col("version").desc_nulls_last()] if versioned else []
    order.append(F.col(BATCH_ORDER_COLUMN).desc())
    return F.row_number().over(Window.partitionBy(*keys).orderBy(*order))


def keep_latest(frame: DataFrame, keys: Sequence[str], versioned: bool = True) -> DataFrame:
    """One row per business key: the latest observation among the batches of ``frame``."""
    return (frame.withColumn("_rank", latest_first(keys, versioned))
            .where(F.col("_rank") == 1)
            .drop("_rank"))
