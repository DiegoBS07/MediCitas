#!/bin/bash
# =============================================================================
# MediCitas analytics plane — one-shot initialization of Airflow (container: airflow-init, image
# airflow; decisions D06.1 and D07.7, step 2.2).
# 1. Migrates the metadata database (airflow in analytics-postgres).
# 2. Ensures the administrator reserved for the evaluator (admin_evaluador, section 6.9) exists
#    with the Admin role, re-applying the password from .env on every run so a change takes effect.
# Idempotent: every docker compose up runs it again. Secrets come from the environment and are
# never echoed.
# =============================================================================
set -euo pipefail

: "${AIRFLOW_ADMIN_USERNAME:?}" "${AIRFLOW_ADMIN_PASSWORD:?}"

log() { echo "[airflow-init] $*"; }

# True when the FAB user exists. The JSON listing is parsed in Python: usernames are compared
# exactly, never as a substring.
admin_exists() {
  airflow users list --output json 2>/dev/null | python -c '
import json, os, sys
users = json.load(sys.stdin)
sys.exit(0 if any(u["username"] == os.environ["AIRFLOW_ADMIN_USERNAME"] for u in users) else 1)
'
}

log "migrating the metadata database"
airflow db migrate

if admin_exists; then
  log "administrator ${AIRFLOW_ADMIN_USERNAME} exists: re-applying its password"
  airflow users reset-password \
    --username "$AIRFLOW_ADMIN_USERNAME" \
    --password "$AIRFLOW_ADMIN_PASSWORD" > /dev/null
else
  log "creating administrator ${AIRFLOW_ADMIN_USERNAME}"
  airflow users create \
    --username "$AIRFLOW_ADMIN_USERNAME" \
    --password "$AIRFLOW_ADMIN_PASSWORD" \
    --role Admin \
    --firstname Admin \
    --lastname Evaluador \
    --email "${AIRFLOW_ADMIN_USERNAME}@medicitas.local" > /dev/null
fi

log "done"
