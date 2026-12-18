#!/bin/bash
#
# --format=CLICKHOUSE round trip: dump tables from a MySQL-compatible server,
# import the dump into ClickHouse the way a user would, and check that
# ClickHouse holds the source values.
#
# The dump uses the "Example ClickHouse export profile" of mydumper.cnf, so
# this test also checks that the profile documented there works. Each
# companion .sql file is run whole with clickhouse-client --multiquery from
# the dump directory, because INSERT ... FROM INFILE reads the .dat file on
# the client side.
#
# One table per kind of value, so a failure names what broke:
#   text_values     VARCHAR with quotes, backslashes, newlines and UTF-8,
#                   DECIMAL, DATETIME, ENUM and NULL
#   native_text     MariaDB UUID, INET4 and INET6 (MariaDB 10.10+ only)
#   binary_values   VARBINARY and BLOB with every byte MySQL escapes
#   json_values     JSON
# Every table is dumped twice: with the profile, and with the profile plus
# --hex-blob.
#
# The sakila sample database of the other migration tests
# (test/prepare_sakila.sh) is dumped and imported the same way, and all its
# tables are compared with the source (test/clickhouse_migration.sh). Its
# ClickHouse tables are created by myloader --no-data from the dump adapted
# by test/adapt_backup_to_target.sh, through the MySQL protocol port of
# ClickHouse, with mydumper.cnf as defaults file.
#
# Usage: test/test_clickhouse_format.sh <mydumper> <mydumper.cnf> [<myloader>]
# Without myloader, sakila is skipped.
# Source server: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password).
# ClickHouse: $CLICKHOUSE_HOST, $CLICKHOUSE_PORT (native protocol),
# $CLICKHOUSE_USER, $CLICKHOUSE_PASSWORD (127.0.0.1:9000, default, no
# password), $CLICKHOUSE_MYSQL_PORT (MySQL protocol port, for myloader;
# 9004), and $CLICKHOUSE_CLIENT, the client command (clickhouse-client,
# or "clickhouse client" when only the single binary is installed).
# Skipped when either server or the client is missing, unless
# CLICKHOUSE_TEST_REQUIRE_DB=1. CLICKHOUSE_TEST_KEEP_WORKDIR=1 keeps the
# dumps and logs. $SAKILA_ARCHIVE is sakila-db.tar.gz, downloaded when missing
# (default: in the source tree).

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
cnf_file="${2:-./mydumper.cnf}"
myloader_bin="${3:-}"

skip() {
  echo "Skipping ClickHouse format test: $*" >&2
  [[ "${CLICKHOUSE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

[[ -x "${mydumper_bin}" ]] || { echo "not executable: ${mydumper_bin}" >&2; exit 1; }
[[ -f "${cnf_file}" ]] || { echo "not found: ${cnf_file}" >&2; exit 1; }
mydumper_bin="$(cd "$(dirname "${mydumper_bin}")" && pwd)/$(basename "${mydumper_bin}")"
cnf_file="$(cd "$(dirname "${cnf_file}")" && pwd)/$(basename "${cnf_file}")"
if [[ -n "${myloader_bin}" ]]; then
  [[ -x "${myloader_bin}" ]] || { echo "not executable: ${myloader_bin}" >&2; exit 1; }
  myloader_bin="$(cd "$(dirname "${myloader_bin}")" && pwd)/$(basename "${myloader_bin}")"
fi
test_dir="$(cd "$(dirname "$0")" && pwd)"
export SAKILA_ARCHIVE="${SAKILA_ARCHIVE:-${test_dir}/../sakila-db.tar.gz}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
# mariadb first, as in test_mydumper.sh: MariaDB 11 client packages only
# install the mysql command with mariadb-client-compat
mysql_exe=$(command -v mariadb || command -v mysql) || skip "no mariadb or mysql client found"
# --no-defaults, as in test_mydumper.sh: no option file adds a password
mysql_cmd=("${mysql_exe}" --no-defaults --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --default-character-set=utf8mb4 --batch --skip-column-names)

if [[ -n "${CLICKHOUSE_CLIENT:-}" ]]; then
  read -r -a ch_client <<< "${CLICKHOUSE_CLIENT}"
elif command -v clickhouse-client >/dev/null 2>&1; then
  ch_client=(clickhouse-client)
elif command -v clickhouse >/dev/null 2>&1; then
  ch_client=(clickhouse client)
else
  skip "no clickhouse-client found (set CLICKHOUSE_CLIENT)"
fi
ch_client+=(--host "${CLICKHOUSE_HOST:-127.0.0.1}" --port "${CLICKHOUSE_PORT:-9000}"
            --user "${CLICKHOUSE_USER:-default}")
[[ -n "${CLICKHOUSE_PASSWORD:-}" ]] && ch_client+=(--password "${CLICKHOUSE_PASSWORD}")
# myloader, through the MySQL protocol port, creates the sakila tables
ch_myloader_conn=(--host "${CLICKHOUSE_HOST:-127.0.0.1}" --port "${CLICKHOUSE_MYSQL_PORT:-9004}"
                  --user "${CLICKHOUSE_USER:-default}")
[[ -n "${CLICKHOUSE_PASSWORD:-}" ]] && ch_myloader_conn+=(--password "${CLICKHOUSE_PASSWORD}")

error=$("${mysql_cmd[@]}" -e "SELECT 1" 2>&1 >/dev/null) ||
  skip "cannot connect to ${mysql_host}:${mysql_port} with ${mysql_exe}: ${error}"
error=$("${ch_client[@]}" -q "SELECT 1" 2>&1 >/dev/null) ||
  skip "cannot connect to ClickHouse: ${error}"

src_db="mydumper_clickhouse_src"
ch_db="mydumper_clickhouse_dst"
sakila_db="mydumper_clickhouse_sakila"
ch_sakila_db="mydumper_clickhouse_sakila_dst"

# The profile is the commented block of mydumper.cnf, uncommented
profile=$(sed -n '/^# Example ClickHouse export profile/,/^$/p' "${cnf_file}" | sed -n 's/^# \([a-z][a-z-]*=.*\)$/\1/p')
grep -q '^format=CLICKHOUSE$' <<< "${profile}" ||
  { echo "the ClickHouse profile was not found in ${cnf_file}" >&2; exit 1; }

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-clickhouse.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${sakila_db}\`" >/dev/null 2>&1
  "${ch_client[@]}" -q "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  "${ch_client[@]}" -q "DROP DATABASE IF EXISTS ${ch_sakila_db}" >/dev/null 2>&1
  if [[ "${CLICKHOUSE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

native_types=$("${mysql_cmd[@]}" -e "SELECT VERSION() LIKE '%MariaDB%' AND
  (SUBSTRING_INDEX(VERSION(), '.', 1) + 0 > 10 OR SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 2), '.', -1) + 0 >= 10)")

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE text_values (
  id INT NOT NULL PRIMARY KEY,
  n  DECIMAL(10,2) NULL,
  d  DATETIME NULL,
  e  ENUM('red','green') NULL,
  s  VARCHAR(100) NULL
) DEFAULT CHARSET=utf8mb4;
INSERT INTO text_values VALUES
  (1, 12.50, '2024-01-02 03:04:05', 'red', 'O''Brien said "hi"'),
  (2, -3.00, '1999-12-31 23:59:59', 'green', 'back\\\\slash\nnew line\ttab\rreturn'),
  (3, 0.00, '2000-01-01 00:00:00', NULL, ''),
  (4, NULL, NULL, NULL, NULL),
  (5, 99999999.99, '2038-01-19 03:14:08', 'red', 'línea ñ 日本語 😀');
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
SQL

if [[ "${native_types}" == "1" ]]; then
  "${mysql_cmd[@]}" "${src_db}" <<SQL || { echo "cannot create native_text" >&2; exit 1; }
CREATE TABLE native_text (
  id  INT NOT NULL PRIMARY KEY,
  u   UUID NULL,
  ip4 INET4 NULL,
  ip6 INET6 NULL
);
INSERT INTO native_text VALUES
  (1, '12345678-1234-5678-abcd-0123456789ab', '192.0.2.1', '2001:db8::1'),
  (2, 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', '0.0.0.0', '::ffff:192.0.2.1'),
  (3, NULL, NULL, NULL);
SQL
fi

# <table> <ClickHouse columns> <source value expressions> <ClickHouse value expressions>
# The value expressions are separated by semicolons.
# Each value is compared as the hex of its text form, 'N' for NULL.
tables=(text_values binary_values json_values)
declare -A ch_columns src_values ch_values
ch_columns[text_values]="id Int32, n Nullable(Decimal(10,2)), d Nullable(DateTime), e Nullable(String), s Nullable(String)"
src_values[text_values]="n; d; e; s"
ch_values[text_values]="toDecimalString(n, 2); toString(d); e; s"
ch_columns[binary_values]="id Int32, b Nullable(String), bl Nullable(String)"
src_values[binary_values]="b; bl"
ch_values[binary_values]="b; bl"
ch_columns[json_values]="id Int32, j Nullable(String)"
src_values[json_values]="j"
ch_values[json_values]="j"
if [[ "${native_types}" == "1" ]]; then
  tables+=(native_text)
  ch_columns[native_text]="id Int32, u Nullable(UUID), ip4 Nullable(IPv4), ip6 Nullable(IPv6)"
  src_values[native_text]="u; ip4; ip6"
  ch_values[native_text]="toString(u); toString(ip4); toString(ip6)"
else
  echo "native_text skipped: the source server has no UUID, INET4 and INET6 types"
fi

# "a; b" -> "id, IFNULL(HEX(CONCAT(a)),'N'), ..." in the given dialect
hex_list() {
  local dialect=$1 list=$2 out="id" col
  IFS=';' read -r -a cols <<< "${list}"
  for col in "${cols[@]}"; do
    col="${col# }"
    if [[ "${dialect}" == source ]]; then
      out+=", IFNULL(HEX(CONCAT(${col})), 'N')"
    else
      out+=", ifNull(hex(${col}), 'N')"
    fi
  done
  echo "${out}"
}

failures=0

# run <label> [extra mydumper options...]
run() {
  local label=$1; shift
  local dir="${workdir}/${label}"
  mkdir -p "${dir}"
  { echo "[mydumper]"; echo "${profile}"; } > "${dir}/mydumper.cnf"

  if ! "${mydumper_bin}" --defaults-file "${dir}/mydumper.cnf" "${conn_args[@]}" \
      -B "${src_db}" -o "${dir}/dump" --sync-thread-lock-mode NO_LOCK -t 1 -v 3 "$@" \
      > "${dir}/mydumper.log" 2>&1; then
    echo "FAIL [${label}] mydumper failed:"
    grep -E 'CRITICAL|ERROR' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    failures=$((failures + ${#tables[@]}))
    return
  fi

  "${ch_client[@]}" --multiquery -q "DROP DATABASE IF EXISTS ${ch_db}; CREATE DATABASE ${ch_db}"

  local table file import_log
  for table in "${tables[@]}"; do
    "${ch_client[@]}" -d "${ch_db}" -q "CREATE TABLE ${table} (${ch_columns[${table}]}) ENGINE = MergeTree ORDER BY id"
    import_log="${dir}/${table}.import.log"
    : > "${import_log}"
    local import_rc=0
    for file in "${dir}/dump/"*".${table}."[0-9]*.sql; do
      [[ -e "${file}" ]] || { echo "no data files for ${table}" >> "${import_log}"; import_rc=1; break; }
      ( cd "${dir}/dump" && "${ch_client[@]}" -d "${ch_db}" --multiquery < "${file##*/}" ) >> "${import_log}" 2>&1 ||
        { import_rc=1; break; }
    done

    if [[ ${import_rc} -ne 0 ]]; then
      failures=$((failures + 1))
      echo "FAIL [${label}] ${table}: ClickHouse could not import the dump:"
      grep -m1 -oE 'Code: [0-9]+\. DB::Exception: [^(]*' "${import_log}" | sed 's/^/       /'
      grep -hv '^$' "${dir}/dump/"*".${table}."[0-9]*.dat 2>/dev/null | head -3 | cut -c1-160 | sed 's/^/       /'
      continue
    fi

    "${mysql_cmd[@]}" "${src_db}" -e "SELECT $(hex_list source "${src_values[${table}]}") FROM ${table} ORDER BY id" \
      > "${dir}/${table}.source.tsv"
    "${ch_client[@]}" -d "${ch_db}" -q "SELECT $(hex_list clickhouse "${ch_values[${table}]}") FROM ${table} ORDER BY id FORMAT TSV" \
      > "${dir}/${table}.clickhouse.tsv"
    if diff -q "${dir}/${table}.source.tsv" "${dir}/${table}.clickhouse.tsv" >/dev/null; then
      echo "ok   [${label}] ${table}"
    else
      failures=$((failures + 1))
      echo "FAIL [${label}] ${table}: ClickHouse holds different values (hex, source < > ClickHouse):"
      diff "${dir}/${table}.source.tsv" "${dir}/${table}.clickhouse.tsv" | grep '^[<>]' | sed 's/^/       /'
    fi
  done
}

source_sql() { "${mysql_cmd[@]}" "$1" -e "$2"; }
clickhouse_sql() { "${ch_client[@]}" -d "$1" -q "$2 FORMAT TSV"; }
source "${test_dir}/clickhouse_migration.sh"

# run_sakila <label> [extra mydumper options...]: sakila dumped with the
# profile, its tables created by myloader --no-data, its data imported with
# clickhouse-client
run_sakila() {
  local label="$1-sakila"; shift
  local dir="${workdir}/${label}" file
  mkdir -p "${dir}"
  { echo "[mydumper]"; echo "${profile}"; } > "${dir}/mydumper.cnf"
  if ! "${mydumper_bin}" --defaults-file "${dir}/mydumper.cnf" "${conn_args[@]}" \
      -B "${sakila_db}" -o "${dir}/dump" --sync-thread-lock-mode NO_LOCK -t 2 -r 5000 -v 3 "$@" \
      > "${dir}/mydumper.log" 2>&1; then
    failures=$((failures + 1))
    echo "FAIL [${label}] mydumper failed:"
    grep -E 'CRITICAL|ERROR' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    return
  fi
  "${ch_client[@]}" -q "DROP DATABASE IF EXISTS ${ch_sakila_db}"
  if ! adapt_to_clickhouse "${dir}/dump" "$("${ch_client[@]}" -q "SELECT version()")"; then
    failures=$((failures + 1))
    echo "FAIL [${label}] adapt_backup_to_target.sh failed"
    return
  fi
  if ! "${myloader_bin}" --defaults-file "${cnf_file}" "${ch_myloader_conn[@]}" -B "${ch_sakila_db}" \
      -d "${dir}/dump" --no-data -v 3 > "${dir}/myloader.log" 2>&1; then
    failures=$((failures + 1))
    echo "FAIL [${label}] myloader --no-data could not create the tables:"
    grep -E 'CRITICAL|ERROR' "${dir}/myloader.log" | head -3 | cut -c1-200 | sed 's/^/       /'
    return
  fi
  for file in "${dir}/dump/"*.sql; do
    [[ "${file}" == *-schema* ]] && continue
    if ! ( cd "${dir}/dump" && "${ch_client[@]}" -d "${ch_sakila_db}" --multiquery < "${file##*/}" ) >> "${dir}/import.log" 2>&1; then
      failures=$((failures + 1))
      echo "FAIL [${label}] ClickHouse could not import ${file##*/}:"
      grep -m1 -oE 'Code: [0-9]+\. DB::Exception: [^(]*' "${dir}/import.log" | sed 's/^/       /'
      return
    fi
  done
  compare_database "${label}" "${sakila_db}" "${ch_sakila_db}"
}

echo "== mydumper.cnf ClickHouse profile: $(echo ${profile}) =="
run profile
run hex_blob --hex-blob
if [[ -n "${myloader_bin}" ]]; then
  load_sakila "${sakila_db}"
  run_sakila profile
  run_sakila hex_blob --hex-blob
else
  echo "sakila skipped: no myloader given"
fi

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} table import(s) failed" >&2
  exit 1
fi
echo "all tables round-trip through ClickHouse"
