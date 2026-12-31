#!/bin/bash
#
# --split-string-pk with automatic splitting must finish, and dump every row
# once, on the tables with a multicolumn key whose first column is a string
# (issue #2508).
#
# A chunk with several values of the first column was split by the second one.
# The index can not be used for the second column with a range of the first:
#   - with an integer second column, each value of it was a SELECT that read
#     the whole range, with several EXPLAIN before, and the dump did not finish
#   - with a string second column, only its first prefixes were dumped, and the
#     dump ended successfully, without the other rows in the metadata either
# With --max-items-per-string-chunk 0 or 1, a key that is the beginning of
# others was dumped twice, and with 0 a value with many rows was an endless loop.
#
# Each dump must finish, have the rows of the source in its metadata, and
# restore to tables with the checksums of the source.
#
# Usage: test/test_split_string_pk_multicolumn.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless SPLIT_STRING_PK_MULTICOLUMN_TEST_REQUIRE_DB=1.
# SPLIT_STRING_PK_MULTICOLUMN_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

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
           --batch --skip-column-names --default-character-set=utf8mb4)

src_db="split_string_mc_src"
dst_db="split_string_mc_dst"
rows=20000
# With an integer second column, and a few values on the first one: the second
# one has to be used
by_second=(few common_prefix one_value case_values)
tables=("${by_second[@]}" many_values string_second string_second_long three quotes short_keys)

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping split string PK multicolumn test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${SPLIT_STRING_PK_MULTICOLUMN_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-split-string-mc.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${SPLIT_STRING_PK_MULTICOLUMN_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT
defaults_file="${workdir}/empty.cnf"
: >"${defaults_file}"

# table <name> <columns of the key> <their definition> <their values, from n>
table() {
  cat <<SQL
CREATE TABLE \`$1\` ($3, v VARCHAR(40), PRIMARY KEY ($2)) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
INSERT INTO \`$1\` SELECT $4, CONCAT('row-', n) FROM n;
SQL
}

{
  cat <<SQL
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE digits (d INT NOT NULL PRIMARY KEY);
INSERT INTO digits VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9);
CREATE TABLE n (n INT PRIMARY KEY);
INSERT INTO n SELECT n FROM
  (SELECT a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 10000 * f.d AS n
   FROM digits a, digits b, digits c, digits e, digits f) numbers
  WHERE n < ${rows};
DROP TABLE digits;
SQL
  # The table of the issue
  table few "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "n % 4, n"
  # Longer than --max-char-size before they are different
  table common_prefix "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "CONCAT('customer-', n % 4), n"
  table one_value "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "'x', n"
  # The same value for the collation
  table case_values "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "ELT(1 + n % 4, 'ab', 'AB', 'Ab', 'b'), n"
  # Several values on each prefix
  table many_values "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "CONCAT(CHAR(97 + n % 26), n DIV 4), n"
  table string_second "s, k" "s VARCHAR(20) NOT NULL, k VARCHAR(20) NOT NULL" "n % 4, CONCAT(CHAR(97 + n % 26), n)"
  table string_second_long "s, k" "s VARCHAR(20) NOT NULL, k VARCHAR(20) NOT NULL" "CONCAT('customer-', n % 4), CONCAT('order-', n)"
  table three "s, a, b" "s VARCHAR(20) NOT NULL, a INT NOT NULL, b INT NOT NULL" "n % 4, n % 3000, n"
  # The values have to be escaped, and the last one is a prefix of the others
  table quotes "s, n" "s VARCHAR(20) NOT NULL, n INT NOT NULL" "ELT(1 + n % 6, 'a''b', 'a\\\\\\\\b', 'a%', 'a_', '', 'a'), n"
  # Not multicolumn: a key that is the beginning of the others, and the same
  # prefix in upper and lower case, must not be dumped twice
  table short_keys "s" "s VARCHAR(20) NOT NULL" "IF(n = 0, '', IF(n = 1, 'a', CONCAT(ELT(1 + n % 4, 'a', 'A', 'a_', 'ab'), n)))"
  echo "DROP TABLE n;"
  (IFS=,; echo "ANALYZE TABLE ${tables[*]};")
} | "${mysql_cmd[@]}" >/dev/null || { echo "cannot create the source tables" >&2; exit 1; }

declare -A src_count src_sum
for t in "${tables[@]}"; do
  src_count[$t]="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${src_db}\`.\`${t}\`")"
  src_sum[$t]="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${src_db}\`.\`${t}\`" | cut -f2)"
done

failures=0
# run <name> <mydumper arguments...>. Each table is a dump of its own, to know
# the ones that do not finish
run() {
  local name="$1" t dump count sum rc
  shift
  for t in "${tables[@]}"; do
    dump="${workdir}/${name}.${t}"
    timeout -s KILL "${SPLIT_STRING_PK_MULTICOLUMN_TEST_TIMEOUT:-60}" "${mydumper_bin}" --defaults-file="${defaults_file}" "${conn_args[@]}" -T "${src_db}.${t}" -o "${dump}" \
      --split-string-pk --debug "$@" >"${dump}.log" 2>&1
    rc=$?
    if [[ "${rc}" -ne 0 ]]; then
      echo "FAIL: ${name}: mydumper of ${t} $([[ "${rc}" -eq 137 ]] && echo "did not finish" || echo "exited with ${rc}")" >&2
      failures=$((failures + 1))
      continue
    fi
    "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"
    if ! "${myloader_bin}" --defaults-file="${defaults_file}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o --threads 4 \
      >"${dump}.load.log" 2>&1; then
      echo "FAIL: ${name}: myloader of ${t} failed:" >&2
      tail -3 "${dump}.load.log" >&2
      failures=$((failures + 1))
      continue
    fi
    count="$(awk -v section="[\`${src_db}\`.\`${t}\`]" '
      $0 == section { in_section = 1; next }
      /^\[/ { in_section = 0 }
      in_section && $1 == "rows" { print $3 }' "${dump}/metadata")"
    sum="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${dst_db}\`.\`${t}\`" | cut -f2)"
    if [[ "${count}" != "${src_count[$t]}" || "${sum}" != "${src_sum[$t]}" ]]; then
      echo "FAIL: ${name}: ${t} has ${count:-no} rows in the metadata of the dump, expected ${src_count[$t]}," \
           "and its restore $([[ "${sum}" == "${src_sum[$t]}" ]] && echo "has" || echo "does not have") the source checksum" >&2
      failures=$((failures + 1))
    fi
  done
  echo "${name}: done"
}

# check_second_column <name>: the second column is used with a single value of
# the first one, and never with a range of it
check_second_column() {
  local name="$1" t log
  for t in "${by_second[@]}"; do
    log="${workdir}/${name}.${t}.log"
    if [[ "$(grep -a "WHERE in TJ" "${log}" | grep -ac '`s` = .*`n`')" -lt 4 ]]; then
      echo "FAIL: ${name}: ${t} was not split by its second column" >&2
      failures=$((failures + 1))
    fi
  done
  if grep -a "WHERE in TJ" "${workdir}/${name}".*.log | grep -aE '`s` (>=|LIKE) .*`(n|k|a)`' | head -1 | grep .; then
    echo "FAIL: ${name}: the second column was used with a range of the first one" >&2
    failures=$((failures + 1))
  fi
}

run small-chunks --threads 4 --rows 500:1000:2000
check_second_column small-chunks
run default --threads 8
run one-thread --threads 1 --rows 500:1000:2000
run no-items-limit --threads 4 --rows 500:1000:2000 --max-items-per-string-chunk 0
run one-item --threads 4 --rows 500:1000:2000 --max-items-per-string-chunk 1
run fixed --threads 4 --rows 1000

if [[ "${failures}" -ne 0 ]]; then
  echo "split string PK multicolumn test: ${failures} failure(s)" >&2
  exit 1
fi
echo "split string PK multicolumn test passed"
