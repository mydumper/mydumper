#!/bin/bash
#
# --rows must dump every row exactly once, and finish, on tables whose integer
# primary key reaches the ends of its type (issue #2466).
#
# With a fixed step (--rows N, or MIN:START:MAX all equal) each empty chunk of
# the key cost a query, so an INT UNSIGNED key from 1 to 4294967295 with
# --rows 2 took two billion queries and the dump never finished. The first
# chunk of a fixed step was aligned in unsigned arithmetic, so near the
# minimum of BIGINT it wrapped above the maximum and mydumper aborted (keys
# from -9223372036854775808 with --rows 3). Distances between the minimum
# and the maximum of a BIGINT key overflowed, and so did max + 1 at the
# maximum of its type.
#
# Each table has a dense block of keys at each end of its type, and a few in
# the middle. Each dump must finish within its timeout, have the rows of the
# source in its metadata, and restore to tables with the checksums of the
# source.
#
# Usage: test/test_integer_pk_type_limits.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless INTEGER_PK_LIMITS_TEST_REQUIRE_DB=1. INTEGER_PK_LIMITS_TEST_KEEP_WORKDIR=1
# keeps the dumps and logs.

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
           --batch --skip-column-names)

src_db="integer_pk_limits_src"
dst_db="integer_pk_limits_dst"
# Keys at each end of each type
block=1500
tables=(u8 u16 u24 u32 u64 s8 s32 s64)

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping integer PK type limits test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${INTEGER_PK_LIMITS_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-integer-pk-limits.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${INTEGER_PK_LIMITS_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT
# The defaults of mydumper and myloader, not those of an installed config file
defaults_file="${workdir}/empty.cnf"
: >"${defaults_file}"

# table <name> <type> <minimum> <maximum>: keys from the minimum and down from
# the maximum, and a few in the middle
table() {
  cat <<SQL
CREATE TABLE \`$1\` (id $2 NOT NULL PRIMARY KEY, v INT);
INSERT IGNORE INTO \`$1\` SELECT $3 + (n - 1), n FROM n;
INSERT IGNORE INTO \`$1\` SELECT $4 - (n - 1), -n FROM n;
INSERT IGNORE INTO \`$1\` SELECT $3 DIV 2 + $4 DIV 2 + n * 1000, 0 FROM n WHERE n <= 5 AND $4 DIV 2 - $3 DIV 2 > 10000;
SQL
}

{
  cat <<SQL
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
-- Numbered from a table of digits: the depth of a recursive CTE is a variable
-- of MySQL that MariaDB names differently
CREATE TABLE digits (d INT NOT NULL PRIMARY KEY);
INSERT INTO digits VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9);
CREATE TABLE n (n INT PRIMARY KEY);
INSERT INTO n SELECT n FROM
  (SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d AS n
   FROM digits a, digits b, digits c, digits e) numbers
  WHERE n <= ${block};
DROP TABLE digits;
SQL
  table u8 "TINYINT UNSIGNED" 0 255
  table u16 "SMALLINT UNSIGNED" 0 65535
  table u24 "MEDIUMINT UNSIGNED" 0 16777215
  table u32 "INT UNSIGNED" 0 4294967295
  table u64 "BIGINT UNSIGNED" 0 18446744073709551615
  table s8 "TINYINT" -128 127
  table s32 "INT" -2147483648 2147483647
  table s64 "BIGINT" -9223372036854775808 9223372036854775807
  echo "DROP TABLE n;"
  (IFS=,; echo "ANALYZE TABLE ${tables[*]};")
} | "${mysql_cmd[@]}" >/dev/null || { echo "cannot create the source tables" >&2; exit 1; }

declare -A src_count src_sum
for t in "${tables[@]}"; do
  src_count[$t]="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${src_db}\`.\`${t}\`")"
  src_sum[$t]="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${src_db}\`.\`${t}\`" | cut -f2)"
done

failures=0
# run <name> <mydumper arguments...>
run() {
  local name="$1" t rows sum rc
  shift
  local dump="${workdir}/${name}"
  timeout 120 "${mydumper_bin}" --defaults-file="${defaults_file}" "${conn_args[@]}" -B "${src_db}" -o "${dump}" "$@" \
    >"${dump}.log" 2>&1
  rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    if [[ "${rc}" -eq 124 ]]; then
      echo "FAIL: ${name}: mydumper did not finish in 120 seconds" >&2
    else
      echo "FAIL: ${name}: mydumper exited with ${rc}:" >&2
      grep -m 3 -E "CRITICAL|ERROR" "${dump}.log" >&2
    fi
    failures=$((failures + 1))
    return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"
  if ! "${myloader_bin}" --defaults-file="${defaults_file}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o --threads 4 \
    >"${dump}.load.log" 2>&1; then
    echo "FAIL: ${name}: myloader failed:" >&2
    tail -3 "${dump}.load.log" >&2
    failures=$((failures + 1))
    return
  fi
  for t in "${tables[@]}"; do
    rows="$(awk -v section="[\`${src_db}\`.\`${t}\`]" '
      $0 == section { in_section = 1; next }
      /^\[/ { in_section = 0 }
      in_section && $1 == "rows" { print $3 }' "${dump}/metadata")"
    sum="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${dst_db}\`.\`${t}\`" | cut -f2)"
    if [[ "${rows}" != "${src_count[$t]}" || "${sum}" != "${src_sum[$t]}" ]]; then
      echo "FAIL: ${name}: ${t} has ${rows:-no} rows in the metadata of the dump, expected ${src_count[$t]}," \
           "and its restore $([[ "${sum}" == "${src_sum[$t]}" ]] && echo "has" || echo "does not have") the source checksum" >&2
      failures=$((failures + 1))
    fi
  done
  echo "${name}: done"
}

# Fixed steps: the one of the issue, a step of one key, and steps that do not
# divide the ends of the types
run fixed-2 --threads 8 --rows 2
run fixed-1 --threads 8 --rows 1
run fixed-3 --threads 8 --rows 3
run fixed-1000 --threads 8 --rows 1000
# Steps that change with the rows of each chunk
run dynamic-small --threads 8 --rows 2:100:1000
run dynamic --threads 8 --rows 100:1000:100000
run dynamic-one-thread --threads 1 --rows 10:100:1000
# The chunks are dumped once all of them are assigned
run defer-1000 --threads 8 --rows 1000 --use-defer
run defer-dynamic --threads 8 --rows 100:1000:100000 --use-defer

if [[ "${failures}" -ne 0 ]]; then
  echo "integer PK type limits test: ${failures} failure(s)" >&2
  exit 1
fi
echo "integer PK type limits test passed"
