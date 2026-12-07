"""Entry point: run one of the four indicators on the Spark Thrift Server (step 9.1; D08.1, E2-9).

    python -m medicitas_analytics.jobs.run_indicator --indicator a|b|c|d --tenant-id <uuid> \\
        --period-from YYYY-MM-DD --period-to YYYY-MM-DD [--breakdown none|professional|service] [--env main|test|perf]

Reads ``<sql-dir>/<indicator>.sql`` (default ``MEDICITAS_INDICATORS_DIR`` or the ``sql/indicators`` folder
of the mounted analytics plane), validates every parameter strictly, substitutes the markers and prints
the result as one JSON object per row. Invalid parameters exit 3; nothing is executed.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.indicators import BREAKDOWNS, Indicator, IndicatorQuery
from medicitas_analytics.infrastructure.catalog import ThriftSqlRunner
from medicitas_analytics.jobs.common import EXIT_OK, run_job

logger = logging.getLogger("medicitas.jobs.run_indicator")

DEFAULT_SQL_DIR = "/opt/medicitas/analytics-plane/sql/indicators"


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def run_indicator(config: AnalyticsConfig, indicator: Indicator, query: IndicatorQuery,
                  sql_dir: Path) -> tuple[str, list[dict[str, Any]]]:
    statement = query.render((sql_dir / f"{indicator.value}.sql").read_text("utf-8"),
                             config.space.warehouse_database)
    with ThriftSqlRunner(config.require_thrift()) as runner:
        columns, rows = runner.query(statement)
    return statement, [{name: _json_value(value) for name, value in zip(columns, row)} for row in rows]


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="medicitas_analytics.jobs.run_indicator", description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=None, help="execution space (default: ANALYTICS_ENV or main)")
    parser.add_argument("--indicator", required=True, help="a, b, c, d or the SQL file name")
    parser.add_argument("--tenant-id", required=True)
    parser.add_argument("--period-from", required=True)
    parser.add_argument("--period-to", required=True)
    parser.add_argument("--breakdown", default="none", help=f"one of {', '.join(BREAKDOWNS)}")
    parser.add_argument("--sql-dir", default=os.environ.get("MEDICITAS_INDICATORS_DIR", DEFAULT_SQL_DIR))
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        indicator = Indicator.parse(args.indicator)
        query = IndicatorQuery.parse(args.tenant_id, args.period_from, args.period_to, args.breakdown)
        config = AnalyticsConfig.from_environment(space=args.env)
        _, rows = run_indicator(config, indicator, query, Path(args.sql_dir))
        for row in rows:
            print(json.dumps(row, ensure_ascii=False))
        logger.info("indicator computed", extra={"fields": {
            "indicator": indicator.value, "rows": len(rows), "breakdown": query.breakdown}})
        return EXIT_OK

    return run_job("run_indicator", body)


if __name__ == "__main__":
    sys.exit(main())
