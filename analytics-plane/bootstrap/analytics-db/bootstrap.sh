#!/bin/sh
# =============================================================================
# MediCitas analytics plane — one-shot bootstrap of analytics-postgres
# (container: analytics-db-bootstrap, image postgres:18).
# Responsibility (Etapa 1, step 1.2): create the databases hive_metastore, airflow, superset and
# analytics_control idempotently, one owner role per database with its password from the
# environment, and REVOKE ALL ... FROM PUBLIC, following database/bootstrap.sh.
# Skeleton only (Etapa 0): it fails on purpose so an unfinished bootstrap is never mistaken for
# a successful one.
# =============================================================================
set -eu

echo "[analytics-db-bootstrap] not implemented yet (Etapa 1, step 1.2)" >&2
exit 1
