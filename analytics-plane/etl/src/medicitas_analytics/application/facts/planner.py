"""Plans the new content of the affected fact partitions (step 6.4; decisions D03.3, D04.7, D05.1; E2-8).

Inputs: the in-scope staged appointments of the publication's batches (``stg_appointments``, one row
per appointment and batch), the published fact and the publication's ``dim_professional``.

1. **Versions.** Across the batches, the highest version of each appointment wins (then the most
   recent batch); the rest are ``SUPERSEDED``. The winner is joined with the published fact, reading
   only its key, ``scheduled_month``, ``applied_version`` and the reschedule links (Parquet column
   pruning): ``version > applied_version`` → ``UPDATED``; no fact → ``INSERTED``; equal →
   ``ALREADY_APPLIED`` (idempotent no-op); lower → ``STALE`` (R11 to quarantine, never applied).
2. **Rows.** Inserted and updated appointments become complete fact rows: hash keys, local date keys
   (``-1`` not applicable, ``-2`` unknown or outside ``dim_date``), status flags, measures and
   lineage. ``professional_key`` is the version whose ``[valid_from_utc, valid_to_utc)`` contains
   ``created_at_utc`` (D04.7). ``created_at`` never changes and existing versions keep their keys,
   so an update of an already published appointment resolves to the same version it had: a status
   change never moves the association; only a rebuilt validity can (declared in D04.7).
3. **Reschedule links (both directions).** ``rescheduled_to_appointment_id`` of an appointment is the
   (latest) appointment whose ``rescheduled_from_id`` points at it, among the published facts and the
   changed ones. A published origin that is not in the batches but whose link changes is rewritten
   with the same ``applied_version`` (``relinked``), and its partition becomes affected.
4. **Partitions (D05.1).** ``affected = new months of the changes ∪ old months of the updated
   appointments ∪ months of the relinked ones``. Each affected partition is rebuilt complete:
   ``previous − (changed ∪ relinked) ∪ changed ∪ relinked``, so every unchanged appointment is kept
   and an appointment that changes month leaves its old partition.

Everything is Spark: no Python code runs per row. ``published_at_utc`` is the publication's
planning instant, the same on every retry of the same publication.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.application.frames import (
    conform,
    latest_first,
    utc_timestamp,
    with_batch_order,
)
from medicitas_analytics.domain.facts import (
    STALE_VERSION_REASON,
    STALE_VERSION_RULE_ID,
    FactChange,
    FactCounts,
)
from medicitas_analytics.domain.schemas import QUARANTINE_SCHEMA, STAGING_SCHEMAS
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.surrogate_keys import appointment_key, clinic_key, service_key
from medicitas_analytics.domain.warehouse import (
    DATE_KEY_MAX,
    DATE_KEY_MIN,
    FACT_PARTITION_COLUMN,
    FACT_SCHEMA,
    NOT_APPLICABLE_KEY,
    STATUS_FLAGS,
    UNKNOWN_KEY,
)

KEY = ("tenant_id", "appointment_id")
CHANGE_COLUMN = "_change"
_RANK = "_rank"
_LINK_TO = "_link_to"
_SECONDS_PER_HOUR = 3600.0


@dataclass
class FactPlan:
    rows: DataFrame          # complete content of every affected partition (FACT_SCHEMA)
    months: tuple[str, ...]  # affected partitions, sorted
    stale: DataFrame         # R11 quarantine rows (QUARANTINE_SCHEMA + batch_id)
    counts: FactCounts
    _persisted: list[DataFrame] = field(default_factory=list, repr=False)

    def stale_of(self, batch_id: str) -> DataFrame:
        """R11 rows of one batch, in the ``quarantine_records`` column order (without ``batch_id``)."""
        return conform(self.stale.where(F.col("batch_id") == batch_id), QUARANTINE_SCHEMA)

    def release(self) -> None:
        for frame in self._persisted:
            frame.unpersist()


def _date_key(local_key: Column, optional: bool) -> Column:
    """``-1`` when an optional milestone did not happen, ``-2`` when a key is missing or outside
    ``dim_date``; otherwise the staged local key (``yyyymmdd``)."""
    missing = NOT_APPLICABLE_KEY if optional else UNKNOWN_KEY
    return (F.when(local_key.isNull(), F.lit(missing))
            .when(local_key.between(DATE_KEY_MIN, DATE_KEY_MAX), local_key)
            .otherwise(F.lit(UNKNOWN_KEY)))


def _change(rank: Column, version: Column, applied_version: Column) -> Column:
    return (F.when(rank > 1, F.lit(FactChange.SUPERSEDED.value))
            .when(applied_version.isNull(), F.lit(FactChange.INSERTED.value))
            .when(version > applied_version, F.lit(FactChange.UPDATED.value))
            .when(version == applied_version, F.lit(FactChange.ALREADY_APPLIED.value))
            .otherwise(F.lit(FactChange.STALE.value)))


class FactPlanner:
    def __init__(self, published_at: datetime) -> None:
        self._published_at = published_at

    @staticmethod
    def _index(published: DataFrame) -> DataFrame:
        return published.select(
            *KEY,
            F.col(FACT_PARTITION_COLUMN).alias("p_month"),
            F.col("applied_version").alias("p_version"),
            F.col("rescheduled_from_appointment_id").alias("p_from"),
            F.col("rescheduled_to_appointment_id").alias("p_to"),
            F.col("created_at_utc").alias("p_created"),
        )

    def plan(self, staged: DataFrame, batch_ids: Sequence[str], published: DataFrame,
             professionals: DataFrame) -> FactPlan:
        index = self._index(published)
        classified = (with_batch_order(staged, batch_ids)
                      .withColumn(_RANK, latest_first(KEY, versioned=True))
                      .join(index, list(KEY), "left")
                      .withColumn(CHANGE_COLUMN, _change(F.col(_RANK), F.col("version"), F.col("p_version")))
                      .persist())
        return self._assemble(classified, index, published, professionals, staged_count=staged.count())

    def rebuild(self, staged: DataFrame, batch_ids: Sequence[str], published: DataFrame, professionals: DataFrame,
                months: Sequence[str] | None = None, scope_batches: Sequence[str] | None = None) -> FactPlan:
        """Reprocess (precision P1 of the decision): rebuilds whole partitions from the staged
        batches, whatever was applied before. ``batch_ids`` should be every applied batch, so the
        latest version of each appointment is global (a reprocess never reverts a newer version).
        The scope is the scheduled ``months`` given, or the months of the latest versions of the
        appointments in ``scope_batches``; months where those appointments are published now are
        added, so an appointment that moved is rebuilt on both sides. Every appointment of the scope
        is rewritten (``UPDATED``, or ``INSERTED`` if it was missing) with fresh dimension keys."""
        if (months is None) == (scope_batches is None):
            raise ValueError("give either the months or the batches of the reprocess scope")
        index = self._index(published)
        ranked = with_batch_order(staged, batch_ids).withColumn(_RANK, latest_first(KEY, versioned=True))
        latest = ranked.where(F.col(_RANK) == 1)
        if months is None:
            scoped = staged.where(F.col("batch_id").isin(*scope_batches)).select(*KEY).distinct()
            targets = latest.join(scoped, list(KEY)).select(FACT_PARTITION_COLUMN)
        else:
            targets = latest.sparkSession.createDataFrame([(month,) for month in months], f"{FACT_PARTITION_COLUMN} string")
        base = sorted({row[0] for row in targets.distinct().collect()})
        moved = (latest.join(index.where(F.col("p_month").isin(*base)), list(KEY)).select(FACT_PARTITION_COLUMN)
                 .unionByName(latest.where(F.col(FACT_PARTITION_COLUMN).isin(*base)).join(index, list(KEY))
                              .select(F.col("p_month").alias(FACT_PARTITION_COLUMN)))) if base else None
        scope = sorted(set(base) | ({row[0] for row in moved.distinct().collect()} if moved is not None else set()))
        classified = (latest.where(F.col(FACT_PARTITION_COLUMN).isin(*scope)) if scope else latest.limit(0)) \
            .join(index, list(KEY), "left") \
            .withColumn(CHANGE_COLUMN, F.when(F.col("p_version").isNull(), F.lit(FactChange.INSERTED.value))
                        .otherwise(F.lit(FactChange.UPDATED.value))) \
            .persist()
        return self._assemble(classified, index, published, professionals, staged_count=classified.count())

    def _assemble(self, classified: DataFrame, index: DataFrame, published: DataFrame, professionals: DataFrame,
                  staged_count: int) -> FactPlan:
        """Rows of every affected partition from the classified staged appointments (``classified`` is
        persisted by the caller and released with the plan)."""
        changed = classified.where(F.col(CHANGE_COLUMN).isin(FactChange.INSERTED.value, FactChange.UPDATED.value))
        unchanged_published = index.join(changed.select(*KEY), list(KEY), "left_anti")

        links = self._links(changed, unchanged_published)
        relinked = (unchanged_published.join(links, list(KEY), "left")
                    .where(~F.col("p_to").eqNullSafe(F.col(_LINK_TO)))
                    .select(*KEY, "p_month", _LINK_TO)
                    .persist())
        changed_rows = self._fact_rows(changed, professionals).join(links, list(KEY), "left") \
            .withColumn("rescheduled_to_appointment_id", F.col(_LINK_TO))

        months = self._affected_months(changed_rows, changed, relinked)
        previous = published.where(F.col(FACT_PARTITION_COLUMN).isin(*months)) if months else published.limit(0)
        replaced = changed.select(*KEY).unionByName(relinked.select(*KEY))
        kept = previous.join(replaced, list(KEY), "left_anti")
        relinked_rows = (previous.join(relinked.select(*KEY, _LINK_TO), list(KEY), "inner")
                         .withColumn("rescheduled_to_appointment_id", F.col(_LINK_TO))
                         .withColumn("published_at_utc", utc_timestamp(self._published_at)))
        rows = (conform(kept, FACT_SCHEMA)
                .unionByName(conform(relinked_rows, FACT_SCHEMA))
                .unionByName(conform(changed_rows, FACT_SCHEMA)))

        changes = {row[CHANGE_COLUMN]: row["count"]
                   for row in classified.groupBy(CHANGE_COLUMN).count().collect()}
        counts = FactCounts.from_changes(staged=staged_count, changes=changes, relinked=relinked.count(),
                                         partitions_affected=len(months))
        return FactPlan(rows=rows, months=months, stale=self._stale(classified), counts=counts,
                        _persisted=[classified, relinked])

    # -- steps --------------------------------------------------------------------------------------
    @staticmethod
    def _links(changed: DataFrame, unchanged_published: DataFrame) -> DataFrame:
        """``(tenant_id, appointment_id, _link_to)``: for each rescheduled appointment, the latest
        appointment (by creation, then id) that was created from it."""
        claims = changed.select(
            "tenant_id", F.col("rescheduled_from_id").alias("origin"), F.col("appointment_id").alias("target"),
            F.col("created_at_utc").alias("created"),
        ).unionByName(unchanged_published.select(
            "tenant_id", F.col("p_from").alias("origin"), F.col("appointment_id").alias("target"),
            F.col("p_created").alias("created"),
        ))
        return (claims.where(F.col("origin").isNotNull())
                .groupBy("tenant_id", "origin")
                .agg(F.max(F.struct("created", "target")).getField("target").alias(_LINK_TO))
                .withColumnRenamed("origin", "appointment_id"))

    @staticmethod
    def _affected_months(changed_rows: DataFrame, changed: DataFrame, relinked: DataFrame) -> tuple[str, ...]:
        months = (changed_rows.select(F.col(FACT_PARTITION_COLUMN).alias("month"))
                  .unionByName(changed.where(F.col("p_month").isNotNull()).select(F.col("p_month").alias("month")))
                  .unionByName(relinked.select(F.col("p_month").alias("month")))
                  .distinct())
        return tuple(sorted(row["month"] for row in months.collect()))

    def _fact_rows(self, changed: DataFrame, professionals: DataFrame) -> DataFrame:
        """Fact rows of the inserted/updated appointments, without ``rescheduled_to_appointment_id``."""
        versions = professionals.where(F.col("professional_key") != UNKNOWN_KEY).select(
            F.col("tenant_id").alias("v_tenant_id"),
            F.col("professional_id").alias("v_professional_id"),
            F.col("professional_key").alias("v_professional_key"),
            F.col("valid_from_utc").alias("v_from"),
            F.col("valid_to_utc").alias("v_to"),
        )
        created = F.col("created_at_utc")
        at_creation = ((F.col("tenant_id") == F.col("v_tenant_id"))
                       & (F.col("professional_id") == F.col("v_professional_id"))
                       & (created >= F.col("v_from")) & (created < F.col("v_to")))
        resolved = changed.join(F.broadcast(versions), at_creation, "left")

        status, tenant = F.col("status"), F.col("tenant_id")
        starts, ends = F.col("starts_at_utc"), F.col("ends_at_utc")
        return resolved.select(
            appointment_key(tenant, F.col("appointment_id")).alias("appointment_key"),
            "tenant_id", "appointment_id",
            clinic_key(tenant).alias("clinic_key"),
            service_key(tenant, F.col("service_id")).alias("service_key"),
            F.coalesce(F.col("v_professional_key"), F.lit(UNKNOWN_KEY)).alias("professional_key"),
            _date_key(F.col("created_date_key"), optional=False).alias("created_date_key"),
            _date_key(F.col("scheduled_date_key"), optional=False).alias("scheduled_date_key"),
            _date_key(F.col("cancelled_date_key"), optional=True).alias("cancelled_date_key"),
            _date_key(F.col("outcome_date_key"), optional=True).alias("outcome_date_key"),
            status.alias("status_code"),
            "created_at_utc",
            starts.alias("scheduled_start_utc"),
            ends.alias("scheduled_end_utc"),
            "scheduled_start_local",
            "cancelled_at_utc",
            "outcome_recorded_at_utc",
            F.col("rescheduled_from_id").alias("rescheduled_from_appointment_id"),
            ((starts.cast("double") - created.cast("double")) / _SECONDS_PER_HOUR).alias("lead_time_hours"),
            ((ends.cast("double") - starts.cast("double")) / 60).cast("int").alias("duration_minutes"),
            *((status == code).cast("int").alias(flag) for code, flag in STATUS_FLAGS.items()),
            F.col("version").alias("applied_version"),
            F.col("batch_id").alias("source_batch_id"),
            utc_timestamp(self._published_at).alias("published_at_utc"),
            FACT_PARTITION_COLUMN,
        )

    def _stale(self, classified: DataFrame) -> DataFrame:
        """R11 ``STALE_VERSION`` rows: the staged record and why it was not applied (contract C9)."""
        staged_columns = STAGING_SCHEMAS[Source.APPOINTMENTS].fieldNames()
        return classified.where(F.col(CHANGE_COLUMN) == FactChange.STALE.value).select(
            F.lit(Source.APPOINTMENTS.value).alias("source"),
            F.concat_ws("/", *KEY).alias("record_key"),
            F.array(F.lit(STALE_VERSION_RULE_ID)).alias("rule_ids"),
            F.array(F.lit(STALE_VERSION_REASON)).alias("reason_codes"),
            F.concat(F.lit(f"{STALE_VERSION_RULE_ID} {STALE_VERSION_REASON}: version "), F.col("version").cast("string"),
                     F.lit(" < applied_version "), F.col("p_version").cast("string")).alias("reason_detail"),
            F.to_json(F.struct(*staged_columns), {"ignoreNullFields": "false"}).alias("raw_record"),
            utc_timestamp(self._published_at).alias("quarantined_at_utc"),
            "batch_id",
        )
