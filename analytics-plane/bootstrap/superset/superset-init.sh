#!/bin/bash
# =============================================================================
# MediCitas analytics plane — one-shot initialization of Superset (container: superset-init, image
# superset; decisions D08.5 and D07.7, steps 2.4 and 9.4).
# 1. superset db upgrade: metadata schema in the superset database of analytics-postgres.
# 2. superset init: built-in roles and permissions (Admin, Gamma, ...).
# 3. provision.py --phase base: administrator from .env and the "MediCitas Warehouse" connection.
# 4. Dashboard bundle (superset/bundle/medicitas, YAML exported by build_bundle.py): zipped with the
#    connection URI injected from SUPERSET_WAREHOUSE_URI and imported with import-dashboards
#    (datasets, charts and the dashboards "Indicadores de citas" and "Operación del pipeline").
# 5. provision.py --phase access: clinic_viewer, clinic_<slug> roles with their RLS rules, the
#    admin.<slug> accounts and the pipeline service account (D09.2, D09.3).
# Idempotent: every docker compose up runs it again (the import overwrites by UUID). Secrets come
# from the environment.
# =============================================================================
set -euo pipefail

readonly SUPERSET_DIR="${SUPERSET_ASSETS_DIR:-/opt/medicitas/superset}"
readonly PROVISION="${SUPERSET_DIR}/provision/provision.py"
readonly BUNDLE_DIR="${SUPERSET_DIR}/bundle/medicitas"

log() { echo "[superset-init] $*"; }

log "upgrading the metadata database"
superset db upgrade

log "synchronizing built-in roles and permissions"
superset init

log "provisioning administrator and warehouse connection"
python "$PROVISION" --phase base

log "importing the dashboard bundle"
bundle_zip="$(mktemp --suffix=.zip)"
python - "$BUNDLE_DIR" "$bundle_zip" <<'PYTHON'
import os
import sys
import zipfile
from pathlib import Path

source, target = Path(sys.argv[1]), sys.argv[2]
uri = os.environ["SUPERSET_WAREHOUSE_URI"]
with zipfile.ZipFile(target, "w") as archive:
    for path in sorted(source.rglob("*.yaml")):
        text = path.read_text("utf-8").replace("${SUPERSET_WAREHOUSE_URI}", uri)
        archive.writestr(f"medicitas_bundle/{path.relative_to(source).as_posix()}", text)
PYTHON
superset import-dashboards --path "$bundle_zip" --username "$SUPERSET_ADMIN_USERNAME"
rm -f "$bundle_zip"

log "provisioning roles, RLS rules and accounts"
python "$PROVISION" --phase access

log "done"
