"""Staging of the records of one source (steps 5.3 and 5.4; decisions D03.3, D03.4).

``SourceStaging.classify`` turns the raw records of a batch into ONE frame where every record has
exactly one ``RecordOutcome``, computed by Spark in a single plan:

1. normalize: keep the raw strings (``_raw`` struct and ``_raw_record`` text) next to the typed
   columns of ``domain.schemas``;
2. ``_prepare`` hook (appointments add the clinic time zone and local dates);
3. evaluate the source's rules (``RecordValidator``);
4. outcome: rejected → excluded by scope (``_exclusions`` hook) → among the remaining candidates,
   ``row_number()`` over the business key by ``version DESC`` keeps one record (VALID) and counts
   the rest as DUPLICATE (D03.3, in-batch part). Ties are broken by the recency instant and then by
   the raw text, so the same batch always stages the same record.

``staged`` and ``quarantined`` project a classified frame onto the staging and quarantine schemas.
The caller persists the classified frame, so the batch is read once for every output.
"""

from __future__ import annotations

from datetime import datetime
from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from medicitas_analytics.application.validator import (
    REASON_CODES_COLUMN,
    REASON_DETAIL_COLUMN,
    RULE_IDS_COLUMN,
    RecordValidator,
)
from medicitas_analytics.domain.appointments import RecordOutcome
from medicitas_analytics.domain.normalization import typed
from medicitas_analytics.domain.rules import CONTRACTS, raw, rules_for
from medicitas_analytics.domain.schemas import (
    CORRUPT_RECORD_COLUMN,
    QUARANTINE_SCHEMA,
    RAW_RECORD_COLUMN,
    RAW_STRUCT_COLUMN,
    RECORD_FIELDS,
    STAGING_SCHEMAS,
)
from medicitas_analytics.domain.sources import Source

OUTCOME_COLUMN = "outcome"
_CANDIDATE_COLUMN = "_candidate"


def conform(frame: DataFrame, schema: StructType) -> DataFrame:
    """Exactly the columns of ``schema``, in its order and with its types."""
    return frame.select(*(F.col(field.name).cast(field.dataType).alias(field.name) for field in schema.fields))


class SourceStaging:
    """Template of the staging of one source; subclasses adjust ``_prepare`` and ``_exclusions``."""

    def __init__(self, source: Source) -> None:
        self._source = source
        self._contract = CONTRACTS[source]
        self._validator = RecordValidator(rules_for(source))

    @property
    def source(self) -> Source:
        return self._source

    # -- classification ---------------------------------------------------------------------------
    def classify(self, raw_records: DataFrame) -> DataFrame:
        evaluated = self._validator.evaluate(self._prepare(self._normalize(raw_records)))
        excluded = [(RecordValidator.is_rejected(), RecordOutcome.REJECTED),
                    *((F.coalesce(condition, F.lit(False)), result) for condition, result in self._exclusions())]
        is_candidate = ~reduce(lambda left, right: left | right, (condition for condition, _ in excluded))
        latest_first = Window.partitionBy(_CANDIDATE_COLUMN, *self._contract.key_fields).orderBy(*self._version_order())

        (first_condition, first_result), *others = excluded
        outcome = F.when(first_condition, F.lit(first_result.value))
        for condition, result in others:
            outcome = outcome.when(condition, F.lit(result.value))
        outcome = (outcome.when(F.row_number().over(latest_first) == 1, F.lit(RecordOutcome.VALID.value))
                   .otherwise(F.lit(RecordOutcome.DUPLICATE.value)))

        return (evaluated
                .withColumn(_CANDIDATE_COLUMN, is_candidate)
                .withColumn(OUTCOME_COLUMN, outcome)
                .drop(_CANDIDATE_COLUMN))

    def _normalize(self, raw_records: DataFrame) -> DataFrame:
        fields = RECORD_FIELDS[self._source]
        raw_struct = F.struct(*(F.col(field.name) for field in fields))
        raw_text = F.coalesce(F.col(CORRUPT_RECORD_COLUMN), F.to_json(raw_struct, {"ignoreNullFields": "false"}))
        return raw_records.select(
            raw_struct.alias(RAW_STRUCT_COLUMN),
            F.col(CORRUPT_RECORD_COLUMN),
            raw_text.alias(RAW_RECORD_COLUMN),
            *(typed(F.col(field.name), field.kind).alias(field.staged_name) for field in fields),
        )

    def _prepare(self, normalized: DataFrame) -> DataFrame:
        """Hook: extra columns the rules or the staging schema need."""
        return normalized

    def _exclusions(self) -> list[tuple[Column, RecordOutcome]]:
        """Hook: valid records that are counted but not staged (scope), in precedence order."""
        return []

    def _version_order(self) -> list[Column]:
        order = [F.col("version").desc_nulls_last()] if self._contract.versioned else []
        if self._contract.recency_field:
            order.append(F.col(self._contract.recency_field).desc_nulls_last())
        order.append(F.col(RAW_RECORD_COLUMN).asc_nulls_last())
        return order

    # -- projections of a classified frame --------------------------------------------------------
    @staticmethod
    def with_outcome(classified: DataFrame, outcome: RecordOutcome) -> DataFrame:
        return classified.where(F.col(OUTCOME_COLUMN) == outcome.value)

    @staticmethod
    def outcome_counts(classified: DataFrame) -> dict[str, int]:
        """Records per outcome (one small aggregation)."""
        return {row[OUTCOME_COLUMN]: row["count"] for row in classified.groupBy(OUTCOME_COLUMN).count().collect()}

    def staged(self, classified: DataFrame) -> DataFrame:
        """VALID records, typed, in the column order of the ``stg_<source>`` table."""
        return conform(self.with_outcome(classified, RecordOutcome.VALID), STAGING_SCHEMAS[self._source])

    def quarantined(self, classified: DataFrame, quarantined_at: datetime) -> DataFrame:
        """REJECTED records as ``quarantine_records`` rows (contract C6): reasons and raw record."""
        key = F.concat_ws("/", *(raw(name) for name in self._contract.key_fields))
        rows = self.with_outcome(classified, RecordOutcome.REJECTED).select(
            F.lit(self._source.value).alias("source"),
            F.when(key != "", key).alias("record_key"),
            F.col(RULE_IDS_COLUMN).alias("rule_ids"),
            F.col(REASON_CODES_COLUMN).alias("reason_codes"),
            F.col(REASON_DETAIL_COLUMN).alias("reason_detail"),
            F.col(RAW_RECORD_COLUMN).alias("raw_record"),
            F.lit(quarantined_at).alias("quarantined_at_utc"),
        )
        return conform(rows, QUARANTINE_SCHEMA)
