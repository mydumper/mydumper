#!/bin/bash
#
# From ClickHouse into a MySQL-compatible server (issue #886): a backup whose
# schema files hold the ClickHouse tables is adapted by
# test/adapt_backup_to_target.sh (source clickhouse:<version>) and restored
# by myloader, and the restored sakila must hold the values of the original.
#
# sakila (test/prepare_sakila.sh) is loaded into the server, dumped with
# --format=CLICKHOUSE, adapted for ClickHouse by adapt_backup_to_target.sh
# and restored into ClickHouse by myloader. Then mydumper dumps it from
# ClickHouse, through its MySQL protocol port, with the [mydumper_clickhouse]
# section of the configuration file: the schema files hold the CREATE
# statements of ClickHouse, and the data files plain INSERT statements.
#
# With a last argument, clickhouse, the backup is restored into ClickHouse
# itself, as another database, and not into the server: mydumper then dumps
# with --format=CLICKHOUSE, as ClickHouse does not read every escape of the
# plain INSERT statements, and the values are compared with the original
# sakila by compare_database (test/clickhouse_migration.sh).
#
# Usage: test/test_clickhouse_adapt_backup.sh <mydumper> <myloader> <mydumper.cnf> [clickhouse]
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
into_clickhouse=0
case "${4:-}" in
  "") ;;
  clickhouse) into_clickhouse=1 ;;
  *) echo "unknown target: $4 (only clickhouse, or none for the server)" >&2; exit 1 ;;
esac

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

clickhouse_spec="clickhouse:$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "${ch_version}")"

sakila_db="mydumper_ch_adapt_sakila"
ch_db="mydumper_ch_adapt_sakila_ch"
restored_db="mydumper_ch_adapt_sakila_restored"
ch_restored_db="mydumper_ch_adapt_sakila_ch_restored"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-clickhouse-adapt.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${sakila_db}\`; DROP DATABASE IF EXISTS \`${restored_db}\`" >/dev/null 2>&1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_restored_db}" >/dev/null 2>&1
  if [[ "${CLICKHOUSE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

source "${test_dir}/clickhouse_migration.sh"
load_sakila "${sakila_db}"
# The target as adapt_backup_to_target.sh names it: vendor:major.minor
target=$(source_spec)
target_name="${target} on ${mysql_host}:${mysql_port}"
target_cmd=("${mysql_cmd[@]}")
target_conn=("${src_conn[@]}")
dump_options=()
if [[ ${into_clickhouse} -eq 1 ]]; then
  target="${clickhouse_spec}"
  target_name="${target} on ${ch_host}:${ch_port}"
  target_cmd=("${ch_cmd[@]}")
  target_conn=("${ch_conn[@]}")
  restored_db="${ch_restored_db}"
  dump_options=(--format=CLICKHOUSE "--fields-enclosed-by='")
fi

fail() {
  echo "FAIL [$1] $2"
  [[ -f "$3" ]] && grep -E 'CRITICAL|ERROR' "$3" | head -3 | cut -c1-200 | sed 's/^/       /'
  exit 1
}

echo "== ${clickhouse_spec} on ${ch_host}:${ch_port} -> ${target_name} =="
: > "${workdir}/empty.cnf"
backup="${workdir}/backup"

# 1. sakila into ClickHouse
"${mydumper_bin}" --defaults-file "${workdir}/empty.cnf" "${src_conn[@]}" -B "${sakila_db}" \
  --format=CLICKHOUSE "--fields-enclosed-by='" --sync-thread-lock-mode NO_LOCK -t 2 -r 5000 -v 3 \
  -o "${backup}" > "${workdir}/mydumper.log" 2>&1 || fail dump "mydumper failed" "${workdir}/mydumper.log"
adapt_to_clickhouse "${backup}" "${ch_version}" || fail clickhouse "adapt_backup_to_target.sh into ClickHouse failed"
"${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}"
"${myloader_bin}" --defaults-file "${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" -d "${backup}" -t 2 -v 3 \
  > "${workdir}/myloader_clickhouse.log" 2>&1 || fail clickhouse "myloader into ClickHouse failed" "${workdir}/myloader_clickhouse.log"

# 2. The backup taken from ClickHouse by mydumper, with the
# [mydumper_clickhouse] section of the configuration file
backup="${workdir}/backup.clickhouse"
"${mydumper_bin}" --defaults-file "${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" "${dump_options[@]}" -t 2 -v 3 \
  -o "${backup}" > "${workdir}/mydumper_clickhouse.log" 2>&1 ||
  fail dump "mydumper from ClickHouse failed" "${workdir}/mydumper_clickhouse.log"
grep -q 'CRITICAL' "${workdir}/mydumper_clickhouse.log" &&
  fail dump "mydumper from ClickHouse logged errors" "${workdir}/mydumper_clickhouse.log"
cp -r "${backup}" "${workdir}/backup.clickhouse.orig"

# 3. Adapted to the target, then restored by myloader
bash "${test_dir}/adapt_backup_to_target.sh" "${clickhouse_spec}" "${target}" "${backup}" > "${workdir}/adapt.log" 2>&1 ||
  { cat "${workdir}/adapt.log"; fail adapt "adapt_backup_to_target.sh failed"; }
"${target_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${restored_db}\`"
"${myloader_bin}" --defaults-file "${cnf_file}" "${target_conn[@]}" -B "${restored_db}" -d "${backup}" -t 2 -v 3 \
  > "${workdir}/myloader.log" 2>&1 || fail restore "myloader into ${target} failed" "${workdir}/myloader.log"
grep -qE 'CRITICAL|ERROR' "${workdir}/myloader.log" && fail restore "myloader into ${target} logged errors" "${workdir}/myloader.log"

failures=0
if [[ ${into_clickhouse} -eq 1 ]]; then
  # 4. The restored ClickHouse database against the original sakila
  source_sql() { "${mysql_cmd[@]}" "$1" -e "$2"; }
  clickhouse_sql() { "${ch_cmd[@]}" "$1" -e "$2"; }
  compare_database clickhouse "${sakila_db}" "${restored_db}"
  if [[ ${failures} -ne 0 ]]; then
    echo "${failures} table(s) differ" >&2
    exit 1
  fi
  echo "all tables restored from ClickHouse"
  exit 0
fi

# 4. Every table of the original sakila against the restored one, values as
# the hex of their text form: ClickHouse keeps the bytes of the text, binary,
# spatial, ENUM and SET values, and the restored columns hold them. A table can
# be empty on both sides (film_text on TiDB, which sakila fills with triggers)
# as long as both queries succeeded
tables=$("${mysql_cmd[@]}" -e "SELECT TABLE_NAME FROM information_schema.TABLES
    WHERE TABLE_SCHEMA = '${sakila_db}' AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME")
for table in ${tables}; do
  list=$("${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(CONCAT('IFNULL(HEX(CONCAT(\`', COLUMN_NAME, '\`)), ''N'')') ORDER BY ORDINAL_POSITION)
      FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '${sakila_db}' AND TABLE_NAME = '${table}' AND EXTRA NOT LIKE '%GENERATED%'")
  # TIMESTAMP values are dumped in UTC, and restored as DATETIME
  "${mysql_cmd[@]}" "${sakila_db}" -e "SET time_zone = '+00:00'; SELECT ${list} FROM \`${table}\`" 2> "${workdir}/${table}.source.err" | LC_ALL=C sort > "${workdir}/${table}.source.tsv"
  source_status=$?  # of the client too: pipefail
  "${mysql_cmd[@]}" "${restored_db}" -e "SELECT ${list} FROM \`${table}\`" 2> "${workdir}/${table}.restored.err" | LC_ALL=C sort > "${workdir}/${table}.restored.tsv"
  restored_status=$?
  rows=$(wc -l < "${workdir}/${table}.source.tsv")
  if [[ ${source_status} -eq 0 && ${restored_status} -eq 0 ]] &&
     cmp -s "${workdir}/${table}.source.tsv" "${workdir}/${table}.restored.tsv"; then
    echo "ok   [${target}] ${table}: ${rows} rows"
  else
    failures=$((failures + 1))
    echo "FAIL [${target}] ${table}: $(wc -l < "${workdir}/${table}.restored.tsv") rows restored, ${rows} in the original"
    grep -h -m1 ERROR "${workdir}/${table}.source.err" "${workdir}/${table}.restored.err" | cut -c1-200 | sed 's/^/       /'
    diff "${workdir}/${table}.source.tsv" "${workdir}/${table}.restored.tsv" | grep '^[<>]' | head -2 | cut -c1-200 | sed 's/^/       /'
  fi
done

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} table(s) differ" >&2
  exit 1
fi
echo "all tables restored from ClickHouse"
