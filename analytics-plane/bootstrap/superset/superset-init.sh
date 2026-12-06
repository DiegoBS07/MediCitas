#!/bin/bash
# =============================================================================
# MediCitas analytics plane — one-shot initialization of Superset (container: superset-init, image
# superset; decisions D08.5 and D07.7, step 2.4).
# 1. superset db upgrade: metadata schema in the superset database of analytics-postgres.
# 2. superset init: built-in roles and permissions (Admin, Gamma, ...).
# 3. provision.py, inside the Superset application context: administrator from .env and the
#    "MediCitas Warehouse" connection to the Spark Thrift Server. Etapa 9 adds the dashboard
#    bundle import, the clinic roles and the RLS rules to this chain.
# Idempotent: every docker compose up runs it again. Secrets come from the environment.
# =============================================================================
set -euo pipefail

readonly PROVISION_DIR="${SUPERSET_PROVISION_DIR:-/opt/medicitas/superset/provision}"

log() { echo "[superset-init] $*"; }

log "upgrading the metadata database"
superset db upgrade

log "synchronizing built-in roles and permissions"
superset init

log "provisioning administrator and warehouse connection"
python "${PROVISION_DIR}/provision.py"

log "done"
