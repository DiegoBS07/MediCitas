"""Record validator: composes quality rules in a single Spark pass (step 5.2; decision D03.4).

``evaluate`` adds three columns in one projection, with no Python loop over rows:

- ``rule_ids`` / ``reason_codes``: arrays with every rule the record breaks (empty = valid), so a
  record with several problems keeps all of them;
- ``reason_detail``: the explanations of those rules, ``"; "``-separated (NULL when valid).
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.domain.rules import Rule

RULE_IDS_COLUMN = "rule_ids"
REASON_CODES_COLUMN = "reason_codes"
REASON_DETAIL_COLUMN = "reason_detail"


class RecordValidator:
    def __init__(self, rules: Sequence[Rule]) -> None:
        if not rules:
            raise ValueError("a validator needs at least one rule")
        self._rules = tuple(rules)

    def evaluate(self, records: DataFrame) -> DataFrame:
        broken = [(F.coalesce(rule.condition, F.lit(False)), rule) for rule in self._rules]
        details = F.concat_ws("; ", *(
            F.when(condition, F.concat(F.lit(f"{rule.rule_id} {rule.reason_code}: "), rule.detail))
            for condition, rule in broken
        ))
        return records.withColumns({
            RULE_IDS_COLUMN: F.array_compact(F.array(*(F.when(c, F.lit(r.rule_id)) for c, r in broken))),
            REASON_CODES_COLUMN: F.array_compact(F.array(*(F.when(c, F.lit(r.reason_code)) for c, r in broken))),
            REASON_DETAIL_COLUMN: F.when(details != "", details),
        })

    @staticmethod
    def is_rejected() -> Column:
        """TRUE for records ``evaluate`` found at least one broken rule in."""
        return F.size(F.col(RULE_IDS_COLUMN)) > 0
