#!/usr/bin/env python3
"""Prints the SQLAlchemy URI of the Airflow metadata database (database ``airflow`` in
analytics-postgres, decision D06.1).

Airflow runs it through ``AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD``, so the password stays in the
environment (decision D09.5) and is URL-encoded: any character is valid in AIRFLOW_DB_PASSWORD,
exactly as with the metadata URI that superset_config.py builds.
"""

import os
import sys
from urllib.parse import quote


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"Environment variable {name} must be set for Airflow")
    return value


def metadata_database_uri() -> str:
    user = quote(os.environ.get("AIRFLOW_DB_USER", "airflow_owner"), safe="")
    password = quote(_required("AIRFLOW_DB_PASSWORD"), safe="")
    host = os.environ.get("AIRFLOW_DB_HOST", "analytics-postgres")
    port = os.environ.get("AIRFLOW_DB_PORT", "5432")
    name = os.environ.get("AIRFLOW_DB_NAME", "airflow")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{name}"


if __name__ == "__main__":
    # No trailing newline: Airflow uses the command output verbatim (a newline would end up in
    # the database name).
    sys.stdout.write(metadata_database_uri())
