"""Staging of appointments (step 5.3; decisions D03.3, D03.5, D03.6, rules R01–R10 of C9).

On top of the generic source staging:

- ``_prepare`` resolves each record's clinic time zone (R10 rejects it when there is none) and
  derives the local wall-clock start, the local date keys and the local month (D03.5): a 19:00
  appointment in Costa Rica is 01:00 UTC of the next day, but stays on its local day and month.
- ``_exclusions`` keeps valid ``held`` (deferred) and ``released`` (out of scope) records out of the
  staged facts, counted (D03.6).
- ``measure`` returns the counters of ``run_metrics`` for the batch.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.application.staging.records import SourceStaging
from medicitas_analytics.application.validator import REASON_CODES_COLUMN
from medicitas_analytics.domain.appointments import DEFERRED_STATUSES, OUT_OF_SCOPE_STATUSES, RecordOutcome
from medicitas_analytics.domain.normalization import local_date_key, local_month, local_timestamp
from medicitas_analytics.domain.reconciliation import StageCounts
from medicitas_analytics.domain.sources import Source

CLINIC_TIMEZONE_COLUMN = "clinic_timezone"


def clinic_timezones(batch_clinics: DataFrame, published: DataFrame) -> DataFrame:
    """``(tenant_id, timezone)`` per clinic: the batch's staged clinics first, then the published
    ones the batch does not carry (step 5.3). Both inputs have at most one row per clinic."""
    from_batch = batch_clinics.select("tenant_id", "timezone")
    return from_batch.unionByName(published.select("tenant_id", "timezone").join(from_batch, "tenant_id", "left_anti"))


class AppointmentStaging(SourceStaging):
    def __init__(self, clinic_timezones: DataFrame) -> None:
        """``clinic_timezones``: one row per clinic, ``(tenant_id, timezone)``."""
        super().__init__(Source.APPOINTMENTS)
        self._clinic_timezones = clinic_timezones.select(
            F.col("tenant_id"), F.col("timezone").alias(CLINIC_TIMEZONE_COLUMN))

    def _prepare(self, normalized: DataFrame) -> DataFrame:
        zone = F.col(CLINIC_TIMEZONE_COLUMN)
        with_zone = normalized.join(F.broadcast(self._clinic_timezones), on="tenant_id", how="left")
        return with_zone.withColumns({
            "scheduled_start_local": local_timestamp(F.col("starts_at_utc"), zone),
            "scheduled_date_key": local_date_key(F.col("starts_at_utc"), zone),
            "scheduled_month": local_month(F.col("starts_at_utc"), zone),
            "created_date_key": local_date_key(F.col("created_at_utc"), zone),
            "cancelled_date_key": local_date_key(F.col("cancelled_at_utc"), zone),
            "outcome_date_key": local_date_key(F.col("outcome_recorded_at_utc"), zone),
        })

    def _exclusions(self) -> list[tuple[Column, RecordOutcome]]:
        status = F.col("status")
        return [(status.isin(*DEFERRED_STATUSES), RecordOutcome.DEFERRED),
                (status.isin(*OUT_OF_SCOPE_STATUSES), RecordOutcome.OUT_OF_SCOPE)]

    def measure(self, raw_records: DataFrame, classified: DataFrame) -> StageCounts:
        """Counters of the batch: ``read`` from the raw records, the rest from the classification."""
        outcomes = self.outcome_counts(classified)
        reasons = (self.with_outcome(classified, RecordOutcome.REJECTED)
                   .select(F.explode(REASON_CODES_COLUMN).alias("reason_code"))
                   .groupBy("reason_code").count().collect())
        return StageCounts.from_outcomes(
            read=raw_records.count(),
            outcomes=outcomes,
            rejected_by_reason={row["reason_code"]: row["count"] for row in reasons},
        )
