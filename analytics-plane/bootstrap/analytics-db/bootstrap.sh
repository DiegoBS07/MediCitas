#!/bin/sh
# =============================================================================
# MediCitas analytics plane — one-shot bootstrap of analytics-postgres
# (container: analytics-db-bootstrap, image postgres:18; decision D07.2, step 1.2).
# Creates the metadata roles and databases idempotently, then exits 0. Same pattern as
# database/bootstrap.sh: secrets come from the environment and reach psql as variables; they are
# never echoed (no -a/-e flags).
# =============================================================================
set -eu

: "${ANALYTICS_POSTGRES_HOST:?}" "${ANALYTICS_POSTGRES_PORT:?}"
: "${ANALYTICS_POSTGRES_USER:?}" "${ANALYTICS_POSTGRES_PASSWORD:?}"
: "${HIVE_METASTORE_DB_PASSWORD:?}" "${AIRFLOW_DB_PASSWORD:?}" "${SUPERSET_DB_PASSWORD:?}"
: "${ANALYTICS_CONTROL_DB_PASSWORD:?}"

export PGPASSWORD="$ANALYTICS_POSTGRES_PASSWORD"
# Idempotent re-runs emit "already exists" notices; only warnings and errors are relevant.
export PGOPTIONS="-c client_min_messages=warning"
PSQL="psql --no-psqlrc --quiet -v ON_ERROR_STOP=1 -h $ANALYTICS_POSTGRES_HOST -p $ANALYTICS_POSTGRES_PORT -U $ANALYTICS_POSTGRES_USER -d postgres"
SCRIPT_DIR="$(dirname "$0")"

echo "[analytics-db-bootstrap] creating roles"
$PSQL \
  -v hive_metastore_pw="$HIVE_METASTORE_DB_PASSWORD" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v superset_pw="$SUPERSET_DB_PASSWORD" \
  -v control_app_pw="$ANALYTICS_CONTROL_DB_PASSWORD" \
  -f "$SCRIPT_DIR/roles.sql" > /dev/null

echo "[analytics-db-bootstrap] creating databases"
$PSQL -f "$SCRIPT_DIR/databases.sql" > /dev/null

echo "[analytics-db-bootstrap] done"
