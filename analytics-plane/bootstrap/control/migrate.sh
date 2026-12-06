#!/bin/bash
# =============================================================================
# MediCitas analytics plane — one-shot migration runner of analytics_control
# (container: analytics-control-migrate, image flyway/flyway; contract C5, step 1.3).
# Applies migrations/ once per execution space (C1): control, control_test, control_perf.
#
# Flyway connects as the analytics-postgres superuser; the afterConnect callback (callbacks/)
# switches to the NOLOGIN owner role on every connection, so every object, including the schema
# history table, belongs to analytics_control_owner (developers' decision, Etapa 1).
# Placeholder: ${controlSchema}. Idempotent: applied versions are skipped; checksums are validated.
# =============================================================================
set -euo pipefail

: "${ANALYTICS_POSTGRES_HOST:?}" "${ANALYTICS_POSTGRES_PORT:?}"
: "${ANALYTICS_POSTGRES_USER:?}" "${ANALYTICS_POSTGRES_PASSWORD:?}"

readonly CONTROL_SCHEMAS=(control control_test control_perf)

for schema in "${CONTROL_SCHEMAS[@]}"; do
  echo "[analytics-control-migrate] migrating schema ${schema}"
  # The password is passed through the environment, never on the command line.
  FLYWAY_PASSWORD="$ANALYTICS_POSTGRES_PASSWORD" flyway \
    -url="jdbc:postgresql://${ANALYTICS_POSTGRES_HOST}:${ANALYTICS_POSTGRES_PORT}/analytics_control" \
    -user="${ANALYTICS_POSTGRES_USER}" \
    -schemas="${schema}" \
    -defaultSchema="${schema}" \
    -locations="filesystem:/flyway/callbacks,filesystem:/flyway/migrations" \
    -placeholders.controlSchema="${schema}" \
    -validateMigrationNaming=true \
    -connectRetries=20 \
    -cleanDisabled=true \
    migrate
done

echo "[analytics-control-migrate] all control schemas migrated"
