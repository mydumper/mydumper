#!/bin/bash
#
# myloader into ClickHouse (issue #886): dump tables from a MySQL-compatible
# server with --format=CLICKHOUSE, restore the dump with myloader through the
# MySQL protocol port of ClickHouse, and check that ClickHouse holds the
# source rows and values.
#
# myloader creates the databases and the tables (translated into MergeTree
# tables ordered by the primary key) and runs the INSERT statements of the
# .dat files itself: no clickhouse-client is needed. Every check also goes
# through the MySQL protocol port, with the mysql client.
#
# One table per kind of value, so a failure names what broke:
#   text_values     INT UNSIGNED, BIGINT, DECIMAL, DATETIME(6), DATE, ENUM,
#                   VARCHAR with quotes, backslashes, newlines and UTF-8, NULL
#   binary_values   VARBINARY and BLOB with every byte MySQL escapes
#   json_values     JSON
#   no_key          a table without a primary key
# The source also has a view, a trigger and a function, which the
# [myloader_clickhouse] section of mydumper.cnf skips, as ClickHouse does not
# run the SQL of MySQL: myloader runs with mydumper.cnf, the file installed as
# /etc/mydumper.cnf, so the test also checks that section.
# The dump is restored from a directory, with several files per table, and
# from a stream.
#
# Usage: test/test_clickhouse_myloader.sh <mydumper> <myloader> <mydumper.cnf>
# Source server: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password).
# ClickHouse: $CLICKHOUSE_HOST, $CLICKHOUSE_MYSQL_PORT (MySQL protocol port),
# $CLICKHOUSE_USER, $CLICKHOUSE_PASSWORD (127.0.0.1:9004, default, no
# password).
# Skipped when either server is missing, unless CLICKHOUSE_TEST_REQUIRE_DB=1.
# CLICKHOUSE_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
cnf_file="${3:-./mydumper.cnf}"

skip() {
  echo "Skipping ClickHouse myloader test: $*" >&2
  [[ "${CLICKHOUSE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

for bin in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${bin}" ]] || { echo "not executable: ${bin}" >&2; exit 1; }
done
[[ -f "${cnf_file}" ]] || { echo "not found: ${cnf_file}" >&2; exit 1; }
cnf_file="$(cd "$(dirname "${cnf_file}")" && pwd)/$(basename "${cnf_file}")"
mydumper_bin="$(cd "$(dirname "${mydumper_bin}")" && pwd)/$(basename "${mydumper_bin}")"
myloader_bin="$(cd "$(dirname "${myloader_bin}")" && pwd)/$(basename "${myloader_bin}")"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
ch_host="${CLICKHOUSE_HOST:-127.0.0.1}"
ch_port="${CLICKHOUSE_MYSQL_PORT:-9004}"
ch_user="${CLICKHOUSE_USER:-default}"
ch_password="${CLICKHOUSE_PASSWORD:-}"

# mariadb first, as in test_mydumper.sh: MariaDB 11 client packages only
# install the mysql command with mariadb-client-compat
mysql_exe=$(command -v mariadb || command -v mysql) || skip "no mariadb or mysql client found"
# --no-defaults, as in test_mydumper.sh: no option file adds a password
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

error=$("${mysql_cmd[@]}" -e "SELECT 1" 2>&1 >/dev/null) ||
  skip "cannot connect to ${mysql_host}:${mysql_port} with ${mysql_exe}: ${error}"
# Only stdout is read from the clients: some print warnings to stderr, as
# the MariaDB 11.8 client about --ssl-verify-server-cert
ch_version=$("${ch_cmd[@]}" -e "SELECT version()" 2>/dev/null) ||
  skip "cannot connect to ClickHouse on ${ch_host}:${ch_port}: $("${ch_cmd[@]}" -e "SELECT 1" 2>&1 >/dev/null)"
# A MySQL server on the ClickHouse port would make the test pointless
"${ch_cmd[@]}" -e "SELECT hostName()" >/dev/null 2>&1 ||
  skip "${ch_host}:${ch_port} is not ClickHouse (version ${ch_version})"

src_db="mydumper_ch_myloader_src"
ch_db="mydumper_ch_myloader_dst"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-clickhouse-myloader.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`" >/dev/null 2>&1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  if [[ "${CLICKHOUSE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE text_values (
  id INT NOT NULL PRIMARY KEY,
  u   INT UNSIGNED NULL,
  big BIGINT NULL,
  n   DECIMAL(10,2) NULL,
  d   DATETIME(6) NULL,
  dt  DATE NULL,
  e   ENUM('red','green') NULL,
  s   VARCHAR(100) NULL,
  KEY (s)
) DEFAULT CHARSET=utf8mb4;
INSERT INTO text_values VALUES
  (1, 4294967295, -9223372036854775808, 12.50, '2024-01-02 03:04:05.123456', '2024-01-02', 'red', 'O''Brien said "hi"'),
  (2, 0, 9223372036854775807, -3.00, '1999-12-31 23:59:59.000000', '1999-12-31', 'green', 'back\\\\slash\nnew line\ttab\rreturn'),
  (3, 1, 0, 0.00, '2000-01-01 00:00:00.5', '2000-01-01', NULL, ''),
  (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (5, 7, 42, 99999999.99, '2038-01-19 03:14:08', '2100-12-31', 'red', 'línea ñ 日本語 😀'),
  (6, 8, 1, 1.00, '1970-01-01 00:00:00', '1970-01-01', 'green', 'epoch');
CREATE TABLE binary_values (
  id INT NOT NULL PRIMARY KEY,
  b  VARBINARY(16) NULL,
  bl BLOB NULL
);
INSERT INTO binary_values VALUES
  (1, 0x00, 0x1A),
  (2, 0x27225C0A0D09, 0x00FF7F80),
  (3, '', ''),
  (4, NULL, NULL),
  (5, 0x41424344, 0x61626364);
CREATE TABLE json_values (
  id INT NOT NULL PRIMARY KEY,
  j  JSON NULL
);
INSERT INTO json_values VALUES
  (1, '{"a": 1, "b": "O''Brien"}'),
  (2, '[1, 2, "x\\\\ny"]'),
  (3, NULL);
CREATE TABLE no_key (
  a INT NULL,
  s VARCHAR(10) NULL
);
INSERT INTO no_key VALUES (1, 'a'), (1, 'a'), (NULL, NULL), (2, 'b');
CREATE VIEW text_summary AS SELECT GROUP_CONCAT(s ORDER BY id SEPARATOR '; ') AS names FROM text_values;
CREATE TRIGGER no_key_bi BEFORE INSERT ON no_key FOR EACH ROW SET NEW.s = IFNULL(NEW.s, '');
CREATE FUNCTION twice(x INT) RETURNS INT DETERMINISTIC RETURN 2 * x;
SQL

# <table> <source value expressions> <ClickHouse value expressions> <order>
# The value expressions are separated by semicolons. Each value is compared
# as the hex of its text form, 'N' for NULL.
tables=(text_values binary_values json_values no_key)
declare -A src_values ch_values order
src_values[text_values]="id; u; big; n; d; dt; e; s"
ch_values[text_values]="toString(id); toString(u); toString(big); toDecimalString(n, 2); toString(d); toString(dt); e; s"
order[text_values]="id"
src_values[binary_values]="id; b; bl"
ch_values[binary_values]="toString(id); b; bl"
order[binary_values]="id"
src_values[json_values]="id; j"
ch_values[json_values]="toString(id); j"
order[json_values]="id"
src_values[no_key]="a; s"
ch_values[no_key]="toString(a); s"
order[no_key]="1, 2"

# "a; b" -> "IFNULL(HEX(CONCAT(a)),'N'), ..." in the given dialect
hex_list() {
  local dialect=$1 list=$2 out="" col
  IFS=';' read -r -a cols <<< "${list}"
  for col in "${cols[@]}"; do
    col="${col# }"
    [[ -n "${out}" ]] && out+=", "
    if [[ "${dialect}" == source ]]; then
      out+="IFNULL(HEX(CONCAT(${col})), 'N')"
    else
      out+="ifNull(hex(${col}), 'N')"
    fi
  done
  echo "${out}"
}

# Empty: the options of /etc/mydumper.cnf, or any other default file, are not used
: > "${workdir}/empty.cnf"
grep -q '^\[myloader_clickhouse\]$' "${cnf_file}" ||
  { echo "the [myloader_clickhouse] section was not found in ${cnf_file}" >&2; exit 1; }
dump_options=(--defaults-file "${workdir}/empty.cnf" "${src_conn[@]}" -B "${src_db}"
              --format=CLICKHOUSE "--fields-enclosed-by='" --triggers --routines --sync-thread-lock-mode NO_LOCK -t 2 -r 2 -c -v 3)
load_options=(--defaults-file "${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" -t 2 -v 3)

failures=0

# check <label>: compares every table of ClickHouse with its source
check() {
  local label=$1 dir="${workdir}/$1" table
  for table in "${tables[@]}"; do
    "${mysql_cmd[@]}" "${src_db}" -e "SELECT $(hex_list source "${src_values[${table}]}") FROM ${table} ORDER BY ${order[${table}]}" \
      > "${dir}/${table}.source.tsv" 2> "${dir}/${table}.source.err"
    "${ch_cmd[@]}" "${ch_db}" -e "SELECT $(hex_list clickhouse "${ch_values[${table}]}") FROM ${table} ORDER BY ${order[${table}]}" \
      > "${dir}/${table}.clickhouse.tsv" 2> "${dir}/${table}.clickhouse.err"
    local src_rows ch_rows
    src_rows=$(wc -l < "${dir}/${table}.source.tsv")
    ch_rows=$("${ch_cmd[@]}" "${ch_db}" -e "SELECT count() FROM ${table}" 2>> "${dir}/${table}.clickhouse.err")
    if [[ "${src_rows}" != "${ch_rows}" ]]; then
      failures=$((failures + 1))
      echo "FAIL [${label}] ${table}: ${ch_rows} rows in ClickHouse, ${src_rows} in the source"
      grep -h ERROR "${dir}/${table}".*.err | head -2 | sed 's/^/       /'
    elif diff -q "${dir}/${table}.source.tsv" "${dir}/${table}.clickhouse.tsv" >/dev/null; then
      echo "ok   [${label}] ${table}: ${ch_rows} rows"
    else
      failures=$((failures + 1))
      echo "FAIL [${label}] ${table}: ClickHouse holds different values (hex, source < > ClickHouse):"
      diff "${dir}/${table}.source.tsv" "${dir}/${table}.clickhouse.tsv" | grep '^[<>]' | sed 's/^/       /'
    fi
  done
}

# loaded <label> <rc>: whether myloader restored the dump without errors
loaded() {
  local label=$1 rc=$2 log="${workdir}/$1/myloader.log"
  if [[ ${rc} -ne 0 ]] || grep -qE 'CRITICAL|ERROR' "${log}"; then
    failures=$((failures + ${#tables[@]}))
    echo "FAIL [${label}] myloader failed (exit code ${rc}):"
    grep -E 'CRITICAL|ERROR|WARNING' "${log}" | head -5 | sed 's/^/       /'
    return 1
  fi
  return 0
}

echo "== ClickHouse ${ch_version} on ${ch_host}:${ch_port} =="

# From a dump directory
label=directory
mkdir -p "${workdir}/${label}"
"${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}"
if ! "${mydumper_bin}" "${dump_options[@]}" -o "${workdir}/${label}/dump" > "${workdir}/${label}/mydumper.log" 2>&1; then
  echo "FAIL [${label}] mydumper failed:"
  grep -E 'CRITICAL|ERROR' "${workdir}/${label}/mydumper.log" | tail -3 | sed 's/^/       /'
  exit 1
fi
"${myloader_bin}" "${load_options[@]}" -d "${workdir}/${label}/dump" > "${workdir}/${label}/myloader.log" 2>&1
loaded "${label}" $? && check "${label}"

# The same dump again, into the tables that exist: --drop-table=TRUNCATE
label=truncate
mkdir -p "${workdir}/${label}"
"${myloader_bin}" "${load_options[@]}" -d "${workdir}/directory/dump" --drop-table=TRUNCATE > "${workdir}/${label}/myloader.log" 2>&1
loaded "${label}" $? && check "${label}"

# From a stream
label=stream
mkdir -p "${workdir}/${label}"
"${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}"
"${mydumper_bin}" "${dump_options[@]}" -o "${workdir}/${label}/dump" --stream 2> "${workdir}/${label}/mydumper.log" |
  "${myloader_bin}" "${load_options[@]}" -d "${workdir}/${label}/load" --stream > "${workdir}/${label}/myloader.log" 2>&1
loaded "${label}" $? && check "${label}"

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "all tables restored into ClickHouse by myloader"
