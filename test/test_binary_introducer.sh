#!/bin/bash
#
# The _binary introducer in INSERT data files.
#
# _binary is written only on binary values (BINARY, VARBINARY, BLOB, BIT and
# GEOMETRY), and only when the data files use a SET NAMES other than binary:
#   - Under SET NAMES binary (the default) every literal is already binary,
#     so no value gets it.
#   - Under SET NAMES utf8mb4, a binary value without it makes MySQL warn
#     "1300 Invalid utf8mb4 character string" on restore.
#   - BINARY_FLAG is not the rule: it is also set on temporal types, _bin
#     collations and MariaDB JSON, UUID and INET, where _binary is useless,
#     rejected (JSON, ERROR 3144) or changes the value (#2291, #2405).
#
# One table holds every kind of column. It is dumped with the default
# SET NAMES and with --set-names=utf8mb4,utf8mb4, and each dump is checked for
# where _binary is written, then restored with myloader: the restore must have
# no warnings and the restored rows must be identical to the source.
#
# Usage: test/test_binary_introducer.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless BINARY_INTRODUCER_TEST_REQUIRE_DB=1. BINARY_INTRODUCER_TEST_KEEP_WORKDIR=1
# keeps the dumps and logs.
#
# mydumper and myloader read an empty --defaults-file, so that the compiled
# defaults are tested: an installed /etc/mydumper.cnf sets
# set-names=utf8mb4,utf8mb4 for MySQL 8 and later in [mydumper_mysql_8] and
# similar sections, which would turn the default run into a utf8mb4 one.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --default-character-set=utf8mb4 --batch --skip-column-names)

src_db="mydumper_binary_introducer_src"
dst_db="mydumper_binary_introducer_dst"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping _binary introducer test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${BINARY_INTRODUCER_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-binary-introducer.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${BINARY_INTRODUCER_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT
: > "${workdir}/empty.cnf"

# Binary columns first: their values are not valid UTF-8
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE t (
  id   INT NOT NULL PRIMARY KEY,
  vb   VARBINARY(8) NULL,
  bn   BINARY(2) NULL,
  bl   BLOB NULL,
  bt   BIT(8) NULL,
  p    POINT NULL,
  d    DATE NULL,
  dt   DATETIME NULL,
  ts   TIMESTAMP NULL,
  tm   TIME NULL,
  v    VARCHAR(10) CHARACTER SET utf8mb4 NULL,
  vbin VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
  j    JSON NULL
) DEFAULT CHARSET=utf8mb4;
INSERT INTO t VALUES
  (1, 0xFF00, 0xFF1A, 0x80FE27, b'11111111', ST_GeomFromText('POINT(1.5 -2)'),
   '2024-01-02', '2024-01-02 03:04:05', '2024-01-02 03:04:05', '03:04:05', 'ñ', 'ñ', '{"a": 1}'),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
SQL

binary_columns=5  # vb, bn, bl, bt, p
checksum_sql="SELECT MD5(GROUP_CONCAT(CONCAT_WS('|', id, HEX(vb), HEX(bn), HEX(bl), HEX(bt), HEX(ST_AsBinary(p)),
  d, dt, ts, tm, HEX(v), HEX(vbin), CAST(j AS CHAR)) ORDER BY id)) FROM t"
source_checksum=$("${mysql_cmd[@]}" "${src_db}" -e "${checksum_sql}")

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

# run <label> <expected number of _binary in row 1> [mydumper options...]
run() {
  local label=$1 expected=$2; shift 2
  local dir="${workdir}/${label}" failures_before=${failures}
  mkdir -p "${dir}"
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"

  if ! "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -B "${src_db}" -T "${src_db}.t" -o "${dir}/dump" \
      --sync-thread-lock-mode NO_LOCK -t 1 -v 3 "$@" > "${dir}/mydumper.log" 2>&1; then
    fail "${label}" "mydumper failed:"
    grep -E 'CRITICAL|ERROR' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    return
  fi

  local data_file found
  data_file=$(ls "${dir}/dump/"*.t.[0-9]*.sql 2>/dev/null | head -1)
  found=$(grep -ao '_binary ' "${data_file}" | wc -l)
  if [[ "${found}" -ne "${expected}" ]]; then
    fail "${label}" "_binary written ${found} times, expected ${expected}:"
    grep -a '^INSERT\|^(' "${data_file}" | LC_ALL=C sed 's/[^[:print:]]/?/g' | cut -c1-300 | sed 's/^/       /'
  fi

  if ! "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -d "${dir}/dump" -B "${dst_db}" -t 1 -v 3 \
      > "${dir}/myloader.log" 2>&1; then
    fail "${label}" "myloader failed:"
    grep -iE 'error|critical' "${dir}/myloader.log" | head -3 | sed 's/^/       /'
    return
  fi
  if grep -q 'Warnings found during INSERT' "${dir}/myloader.log"; then
    fail "${label}" "the restore had warnings:"
    grep -A1 'Warnings found during INSERT' "${dir}/myloader.log" | head -4 | sed 's/^/       /'
  fi
  if [[ "$("${mysql_cmd[@]}" "${dst_db}" -e "${checksum_sql}")" != "${source_checksum}" ]]; then
    fail "${label}" "the restored rows differ from the source"
  fi
  [[ ${failures} -eq ${failures_before} ]] && echo "ok   [${label}] _binary written ${found} times, restored without warnings"
}

run set_names_binary 0
run set_names_utf8mb4 "${binary_columns}" --set-names=utf8mb4,utf8mb4 --default-character-set=utf8mb4,utf8mb4

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "_binary is written only where it is needed, and both dumps restore identically"
