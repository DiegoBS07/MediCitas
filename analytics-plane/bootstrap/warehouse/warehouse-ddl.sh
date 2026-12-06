#!/bin/bash
# =============================================================================
# MediCitas analytics plane — one-shot catalog bootstrap (container: warehouse-ddl, image spark;
# decisions D07.3 and D07.7, steps 1.5 and 1.7).
#
# 1. As root: creates the lake roots of every execution space (C1/C2) on the shared volume and
#    gives them the common lake group with g+rwX and setgid directories, so the Airflow (50000),
#    Spark (185) and Hive (1000) users, all members of that group, can write each other's output.
# 2. As the spark user: runs the idempotent sql/ddl/NN_*.sql files in order, once per space, with
#    --hivevar env_suffix=<''|_test|_perf> and --hivevar lake_root=<space root>.
# =============================================================================
set -euo pipefail

: "${ANALYTICS_LAKE_GID:?}"
readonly LAKE_ROOT="${ANALYTICS_LAKE_ROOT:-/opt/medicitas/lake}"
readonly DDL_DIR="${WAREHOUSE_DDL_DIR:-/opt/medicitas/ddl}"
readonly DRIVER_MEMORY="${WAREHOUSE_DDL_DRIVER_MEMORY:-512m}"
readonly SPARK_UID=185

# space | HMS database suffix (contract C1)
readonly SPACES=("main|" "test|_test" "perf|_perf")
# Lake roots per space (contract C2); deeper levels are created by the jobs. The pub=initial
# directories are the empty first LOCATION of the non-partitioned warehouse and meta tables
# (20_dw.sql, 21_meta.sql, Etapa 6): they must exist so those tables read as empty, not as missing.
readonly SPACE_LAYOUT=(raw/_incoming staging quarantine warehouse meta/gate
  warehouse/dim_date/pub=initial warehouse/dim_clinic/pub=initial warehouse/dim_service/pub=initial
  warehouse/dim_professional/pub=initial warehouse/dim_appointment_status/pub=initial
  warehouse/fact_appointment meta/load_status/pub=initial meta/pipeline_runs/pub=initial)

log() { echo "[warehouse-ddl] $*"; }

prepare_lake() {
  local entry space dir
  for entry in "${SPACES[@]}"; do
    space="${entry%%|*}"
    for dir in "${SPACE_LAYOUT[@]}"; do
      install -d "${LAKE_ROOT}/${space}/${dir}"
    done
  done
  # Only entries that are not compliant yet are changed, so re-runs stay cheap on a large lake.
  find "$LAKE_ROOT" ! -group "$ANALYTICS_LAKE_GID" -exec chgrp -h "$ANALYTICS_LAKE_GID" {} +
  find "$LAKE_ROOT" -type d ! -perm -2070 -exec chmod g+rwxs {} +
  find "$LAKE_ROOT" -type f ! -perm -0060 -exec chmod g+rw {} +
  log "lake roots ready under ${LAKE_ROOT} (group ${ANALYTICS_LAKE_GID}, g+rwX, setgid)"
}

# The NN_*.sql files of the directory, in lexical (= execution) order.
ddl_files() {
  find "$DDL_DIR" -maxdepth 1 -type f -name '[0-9][0-9]_*.sql' | sort
}

run_ddl_for_space() {
  local space="$1" suffix="$2" script
  script="$(mktemp --suffix=.sql)"
  # One Spark application per space: the files are concatenated in order (each ends with ';').
  ddl_files | xargs cat > "$script"
  chmod 0644 "$script"
  log "space ${space}: applying $(ddl_files | xargs -n1 basename | paste -sd ' ')"
  run_as_spark /opt/spark/bin/spark-sql \
    --master 'local[1]' \
    --driver-memory "$DRIVER_MEMORY" \
    --conf spark.ui.enabled=false \
    --hivevar "env_suffix=${suffix}" \
    --hivevar "lake_root=${LAKE_ROOT}/${space}" \
    -S -f "$script"
  rm -f "$script"
}

run_as_spark() {
  # umask 002 keeps new files group-writable; HOME must be writable for the CLI history file.
  (umask 0002 && HOME=/tmp exec setpriv --reuid="$SPARK_UID" --regid="$SPARK_UID" \
     --groups="$ANALYTICS_LAKE_GID" -- "$@")
}

main() {
  if [[ -z "$(ddl_files)" ]]; then
    log "no NN_*.sql files found in ${DDL_DIR}" >&2
    exit 1
  fi
  prepare_lake
  local entry
  for entry in "${SPACES[@]}"; do
    run_ddl_for_space "${entry%%|*}" "${entry#*|}"
  done
  log "done"
}

main "$@"
