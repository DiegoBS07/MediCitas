#!/bin/bash
# Renders /opt/hive/conf/hive-site.xml from the template with values taken from the environment,
# then runs the given command (for example schematool in hive-metastore-init) or, without
# arguments, the official entrypoint of apache/hive (which starts the metastore service).
set -euo pipefail

readonly TEMPLATE=/opt/hive/conf/hive-site.xml.template
readonly TARGET=/opt/hive/conf/hive-site.xml
readonly VARIABLES=(
  HIVE_METASTORE_DB_HOST
  HIVE_METASTORE_DB_PORT
  HIVE_METASTORE_DB_NAME
  HIVE_METASTORE_DB_USER
  HIVE_METASTORE_DB_PASSWORD
)

# Escapes the five XML special characters so any password is a valid element value.
xml_escape() {
  local value=$1
  value=${value//&/&amp;}
  value=${value//</&lt;}
  value=${value//>/&gt;}
  value=${value//\"/&quot;}
  value=${value//\'/&apos;}
  printf '%s' "$value"
}

# Escapes the characters that are special in the replacement part of a sed s||| command.
sed_replacement_escape() {
  printf '%s' "$1" | sed -e 's/[\\|&]/\\&/g'
}

render() {
  local content name value
  content=$(<"$TEMPLATE")
  for name in "${VARIABLES[@]}"; do
    value=${!name:?"$name must be set"}
    value=$(sed_replacement_escape "$(xml_escape "$value")")
    content=$(printf '%s' "$content" | sed -e "s|@${name}@|${value}|g")
  done
  umask 077
  printf '%s\n' "$content" > "$TARGET"
}

render

if [[ $# -gt 0 ]]; then
  exec "$@"
fi
exec /entrypoint.sh
