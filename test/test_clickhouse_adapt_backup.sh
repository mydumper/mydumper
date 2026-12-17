#!/bin/bash
#
# From ClickHouse into a MySQL-compatible server (issue #886): a backup whose
# schema files hold the ClickHouse tables is adapted by
# test/adapt_backup_to_target.sh (source clickhouse:<version>) and restored
# by myloader, and the restored sakila must hold the values of the original.
#
# mydumper can not dump from ClickHouse yet, so the backup is the one it
# would write: sakila (test/prepare_sakila.sh) is loaded into the server,
# dumped with --format=CLICKHOUSE and restored into ClickHouse by myloader,
# then the schema files of that dump are replaced by the SHOW CREATE TABLE
# and SHOW CREATE DATABASE of ClickHouse, and the files of the views,
# triggers and routines, which ClickHouse does not have, are removed. The
# data files are the ones of the dump: plain INSERT statements.
#
# Usage: test/test_clickhouse_adapt_backup.sh <mydumper> <myloader> <mydumper.cnf>
# Server (the original sakila and the target): $MYSQL_HOST, $MYSQL_TCP_PORT,
# $MYSQL_USER, $MYSQL_PASSWORD (127.0.0.1:3306, root, no password).
# ClickHouse: $CLICKHOUSE_HOST, $CLICKHOUSE_MYSQL_PORT (MySQL protocol port),
# $CLICKHOUSE_USER, $CLICKHOUSE_PASSWORD (127.0.0.1:9004, default, no
# password).
# Skipped when either server is missing, unless CLICKHOUSE_TEST_REQUIRE_DB=1.
# CLICKHOUSE_TEST_KEEP_WORKDIR=1 keeps the dumps and logs. $SAKILA_ARCHIVE is
# sakila-db.tar.gz, downloaded when missing (default: in the source tree).

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
cnf_file="${3:-./mydumper.cnf}"

skip() {
  echo "Skipping ClickHouse adapt backup test: $*" >&2
  [[ "${CLICKHOUSE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

for bin in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${bin}" ]] || { echo "not executable: ${bin}" >&2; exit 1; }
done
[[ -f "${cnf_file}" ]] || { echo "not found: ${cnf_file}" >&2; exit 1; }
command -v python3 >/dev/null || skip "no python3, needed by adapt_backup_to_target.sh from ClickHouse"
cnf_file="$(cd "$(dirname "${cnf_file}")" && pwd)/$(basename "${cnf_file}")"
mydumper_bin="$(cd "$(dirname "${mydumper_bin}")" && pwd)/$(basename "${mydumper_bin}")"
myloader_bin="$(cd "$(dirname "${myloader_bin}")" && pwd)/$(basename "${myloader_bin}")"
test_dir="$(cd "$(dirname "$0")" && pwd)"
export SAKILA_ARCHIVE="${SAKILA_ARCHIVE:-${test_dir}/../sakila-db.tar.gz}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
ch_host="${CLICKHOUSE_HOST:-127.0.0.1}"
ch_port="${CLICKHOUSE_MYSQL_PORT:-9004}"
ch_user="${CLICKHOUSE_USER:-default}"
ch_password="${CLICKHOUSE_PASSWORD:-}"

mysql_exe=$(command -v mariadb || command -v mysql) || skip "no mariadb or mysql client found"
client_args=(--no-defaults --protocol=tcp --batch --skip-column-names)
mysql_cmd=("${mysql_exe}" "${client_args[@]}" --host "${mysql_host}" --port "${mysql_port}"
           --user "${mysql_user}" --default-character-set=utf8mb4)
[[ -n "${mysql_password}" ]] && mysql_cmd+=("--password=${mysql_password}")
ch_cmd=("${mysql_exe}" "${client_args[@]}" --host "${ch_host}" --port "${ch_port}" --user "${ch_user}")
[[ -n "${ch_password}" ]] && ch_cmd+=("--password=${ch_password}")
src_conn=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
[[ -n "${mysql_password}" ]] && src_conn+=(--password "${mysql_password}")
ch_conn=(--host "${ch_host}" --port "${ch_port}" --user "${ch_user}")
[[ -n "${ch_password}" ]] && ch_conn+=(--password "${ch_password}")

# Only stdout is read from the clients: some print warnings to stderr
version=$("${mysql_cmd[@]}" -e "SELECT VERSION()" 2>/dev/null) ||
  skip "cannot connect to ${mysql_host}:${mysql_port}: $("${mysql_cmd[@]}" -e "SELECT 1" 2>&1 >/dev/null)"
ch_version=$("${ch_cmd[@]}" -e "SELECT version()" 2>/dev/null) ||
  skip "cannot connect to ClickHouse on ${ch_host}:${ch_port}: $("${ch_cmd[@]}" -e "SELECT 1" 2>&1 >/dev/null)"
"${ch_cmd[@]}" -e "SELECT hostName()" >/dev/null 2>&1 ||
  skip "${ch_host}:${ch_port} is not ClickHouse (version ${ch_version})"

# The target as adapt_backup_to_target.sh names it: vendor:major.minor
major_minor=$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "${version}")
case "${version}" in
  *TiDB*)    target="tidb:$(sed -nE 's/.*TiDB-v([0-9]+\.[0-9]+).*/\1/p' <<< "${version}")" ;;
  *MariaDB*) target="mariadb:${major_minor}" ;;
  *)         target="mysql:${major_minor}" ;;
esac
source_spec="clickhouse:$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "${ch_version}")"

sakila_db="mydumper_ch_adapt_sakila"
ch_db="mydumper_ch_adapt_sakila_ch"
restored_db="mydumper_ch_adapt_sakila_restored"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-clickhouse-adapt.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${sakila_db}\`; DROP DATABASE IF EXISTS \`${restored_db}\`" >/dev/null 2>&1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  if [[ "${CLICKHOUSE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

source "${test_dir}/clickhouse_migration.sh"
load_sakila "${sakila_db}"

fail() {
  echo "FAIL [$1] $2"
  [[ -f "$3" ]] && grep -E 'CRITICAL|ERROR' "$3" | head -3 | cut -c1-200 | sed 's/^/       /'
  exit 1
}

echo "== ${source_spec} on ${ch_host}:${ch_port} -> ${target} on ${mysql_host}:${mysql_port} =="
: > "${workdir}/empty.cnf"
backup="${workdir}/backup"

# 1. sakila into ClickHouse
"${mydumper_bin}" --defaults-file "${workdir}/empty.cnf" "${src_conn[@]}" -B "${sakila_db}" \
  --format=CLICKHOUSE "--fields-enclosed-by='" --sync-thread-lock-mode NO_LOCK -t 2 -r 5000 -v 3 \
  -o "${backup}" > "${workdir}/mydumper.log" 2>&1 || fail dump "mydumper failed" "${workdir}/mydumper.log"
"${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}"
"${myloader_bin}" --defaults-file "${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" -d "${backup}" -t 2 -v 3 \
  > "${workdir}/myloader_clickhouse.log" 2>&1 || fail clickhouse "myloader into ClickHouse failed" "${workdir}/myloader_clickhouse.log"

# 2. The backup as taken from ClickHouse: its CREATE statements
rm -f "${backup}"/*-schema-view.sql "${backup}"/*-schema-triggers.sql "${backup}"/*-schema-routines.sql \
      "${backup}"/*-schema-events.sql "${backup}"/*-schema-post.sql
for file in "${backup}"/*-schema.sql "${backup}"/*-schema-create.sql; do
  table=$(basename "${file}")
  table=${table#*.}
  table=${table%-schema.sql}
  {
    grep '^/\*!' "${file}"
    if [[ "${file}" == *-schema-create.sql ]]; then
      "${ch_cmd[@]}" --raw -e "SHOW CREATE DATABASE ${ch_db}"
    elif "${ch_cmd[@]}" -e "EXISTS TABLE ${ch_db}.\`${table}\`" 2>/dev/null | grep -q 1; then
      "${ch_cmd[@]}" --raw -e "SHOW CREATE TABLE ${ch_db}.\`${table}\`"
    else
      # The placeholder table of a view, which myloader skipped
      rm -f "${file}"
      continue
    fi
    echo ";"
  } > "${file}.clickhouse" && mv "${file}.clickhouse" "${file}"
done
cp -r "${backup}" "${workdir}/backup.clickhouse"

# 3. Adapted to the target, then restored by myloader
bash "${test_dir}/adapt_backup_to_target.sh" "${source_spec}" "${target}" "${backup}" > "${workdir}/adapt.log" 2>&1 ||
  { cat "${workdir}/adapt.log"; fail adapt "adapt_backup_to_target.sh failed"; }
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${restored_db}\`"
"${myloader_bin}" --defaults-file "${cnf_file}" "${src_conn[@]}" -B "${restored_db}" -d "${backup}" -t 2 -v 3 \
  > "${workdir}/myloader.log" 2>&1 || fail restore "myloader into ${target} failed" "${workdir}/myloader.log"
grep -qE 'CRITICAL|ERROR' "${workdir}/myloader.log" && fail restore "myloader into ${target} logged errors" "${workdir}/myloader.log"

# 4. Every table of the original sakila against the restored one, values as
# the hex of their text form: ClickHouse keeps the bytes of the text, binary,
# spatial, ENUM and SET values, and the restored columns hold them
failures=0
tables=$("${mysql_cmd[@]}" -e "SELECT TABLE_NAME FROM information_schema.TABLES
    WHERE TABLE_SCHEMA = '${sakila_db}' AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME")
for table in ${tables}; do
  list=$("${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(CONCAT('IFNULL(HEX(CONCAT(\`', COLUMN_NAME, '\`)), ''N'')') ORDER BY ORDINAL_POSITION)
      FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '${sakila_db}' AND TABLE_NAME = '${table}' AND EXTRA NOT LIKE '%GENERATED%'")
  # TIMESTAMP values are dumped in UTC, and restored as DATETIME
  "${mysql_cmd[@]}" "${sakila_db}" -e "SET time_zone = '+00:00'; SELECT ${list} FROM \`${table}\`" 2>/dev/null | LC_ALL=C sort > "${workdir}/${table}.source.tsv"
  "${mysql_cmd[@]}" "${restored_db}" -e "SELECT ${list} FROM \`${table}\`" 2> "${workdir}/${table}.restored.err" | LC_ALL=C sort > "${workdir}/${table}.restored.tsv"
  rows=$(wc -l < "${workdir}/${table}.source.tsv")
  if cmp -s "${workdir}/${table}.source.tsv" "${workdir}/${table}.restored.tsv" && [[ "${rows}" -gt 0 ]]; then
    echo "ok   [${target}] ${table}: ${rows} rows"
  else
    failures=$((failures + 1))
    echo "FAIL [${target}] ${table}: $(wc -l < "${workdir}/${table}.restored.tsv") rows restored, ${rows} in the original"
    grep -h -m1 ERROR "${workdir}/${table}.restored.err" | cut -c1-200 | sed 's/^/       /'
    diff "${workdir}/${table}.source.tsv" "${workdir}/${table}.restored.tsv" | grep '^[<>]' | head -2 | cut -c1-200 | sed 's/^/       /'
  fi
done

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} table(s) differ" >&2
  exit 1
fi
echo "all tables restored from ClickHouse"
