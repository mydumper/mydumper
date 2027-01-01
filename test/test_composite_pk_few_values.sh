#!/bin/bash
#
# --rows must split the tables with a composite integer primary key whose
# first column has few values (issue #2490), and dump every row exactly once.
#
# The range of the first column was compared with the rows of a chunk: a key
# like (ServerID, OstUniqueNum) with ServerID from 1 to 4 was "too small to
# split", and the table was dumped by one thread, in one file.
#
# Each dump must have the rows of the source in its metadata, and restore to
# tables with the checksums of the source. With a fixed --rows, the tables with
# few values on the first column must have several files, none of them with
# many more rows than --rows.
#
# Usage: test/test_composite_pk_few_values.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless COMPOSITE_PK_TEST_REQUIRE_DB=1. COMPOSITE_PK_TEST_KEEP_WORKDIR=1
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

src_db="composite_pk_src"
dst_db="composite_pk_dst"
total=20000
# Several rows per value of the first column: they must be split by rows
split=(few hundreds negative skewed constant three sparse above gaps mostly_one)
# Not split by rows, or only by the values of the first column
others=(second_string third_string single single_negative wide unique_null)
tables=("${split[@]}" "${others[@]}")

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping composite PK test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${COMPOSITE_PK_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-composite-pk.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${COMPOSITE_PK_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT
# The defaults of mydumper and myloader, not those of an installed config file
defaults_file="${workdir}/empty.cnf"
: >"${defaults_file}"
# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
# by default: myloader enables it for the restore when it is off
myloader_cnf="${workdir}/myloader.cnf"
: >"${myloader_cnf}"
if [[ "$("${mysql_cmd[@]}" -e "SELECT @@GLOBAL.local_infile" 2>/dev/null)" == "0" ]]; then
  printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"
fi

# table <name> <columns of the key> <their definition> <their values, from n> [UNIQUE]
table() {
  local columns="$2" definition="$3" values="$4"
  cat <<SQL
CREATE TABLE \`$1\` (${definition}, v VARCHAR(40), ${5:-PRIMARY} KEY (${columns}));
INSERT INTO \`$1\` SELECT ${values}, CONCAT('row-', n) FROM n;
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
  WHERE n < ${total};
DROP TABLE digits;
SQL
  # The table of the issue
  table few "a, b" "a SMALLINT UNSIGNED NOT NULL, b BIGINT UNSIGNED NOT NULL" "n % 4 + 1, n"
  # A chunk has several values of the first column
  table hundreds "a, b" "a BIGINT NOT NULL, b BIGINT NOT NULL" "n % 300, n"
  table negative "a, b" "a TINYINT NOT NULL, b INT NOT NULL" "n % 5 * 60 - 128, n - 10000"
  # One value has most of the rows, and is between values with a few
  table skewed "a, b" "a INT NOT NULL, b INT NOT NULL" "IF(n % 10 = 0, n % 200, 77), n"
  table constant "a, b" "a INT NOT NULL, b INT NOT NULL" "7, n"
  # The second column has few values too
  table three "a, b, c" "a TINYINT NOT NULL, b SMALLINT NOT NULL, c INT NOT NULL" "n % 2, n % 6, n"
  # The second column has the ends of its type and a dense block
  table sparse "a, b" "a TINYINT UNSIGNED NOT NULL, b BIGINT NOT NULL" \
    "n % 3, CASE WHEN n < 3 THEN -9223372036854775808 WHEN n < 6 THEN 9223372036854775807 ELSE n * IF(n < 1000, 1000000007, 1) END"
  # More values than --rows 1000, with 16 rows each
  table above "a, b" "a INT NOT NULL, b INT NOT NULL" "n % 1200, n"
  # The range is much larger than the number of values
  table gaps "a, b" "a INT NOT NULL, b INT NOT NULL" "n % 8 * 1000000, n"
  # Many values with one row, and one with most of the rows
  table mostly_one "a, b" "a INT NOT NULL, b INT NOT NULL" "IF(n % 8 = 0, n, 5001), n"
  table second_string "a, b" "a INT NOT NULL, b VARCHAR(20) NOT NULL" "n % 4, CONCAT('k', n)"
  table third_string "a, b, c" "a INT NOT NULL, b INT NOT NULL, c VARCHAR(20) NOT NULL" "n % 2, n % 6, CONCAT('k', n)"
  table single "a" "a INT NOT NULL" "n"
  table single_negative "a" "a INT NOT NULL" "n - 10000"
  table wide "a, b" "a INT NOT NULL, b INT NOT NULL" "n DIV 2, n"
  table unique_null "a, b" "a INT, b INT" "NULLIF(n % 4, 0), NULLIF(n, 5)" UNIQUE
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
  if ! "${myloader_bin}" --defaults-file="${myloader_cnf}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o --threads 4 \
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

# check_files <name> <rows>: the rows of each file are the "row-" of its lines
check_files() {
  local name="$1" rows="$2" t files largest
  [[ -f "${workdir}/${name}/metadata" ]] || return
  for t in "${split[@]}"; do
    files="$(ls "${workdir}/${name}/${src_db}.${t}".[0-9]*.sql | wc -l)"
    largest="$(grep -c "row-" "${workdir}/${name}/${src_db}.${t}".[0-9]*.sql | cut -d: -f2 | sort -n | tail -1)"
    # The second number of a file name is only for --chunk-filesize
    if ls "${workdir}/${name}/" | grep -qE "^${src_db}\.${t}\.[0-9]+\.[0-9]+\."; then
      echo "FAIL: ${name}: ${t} has files with a second number, without --chunk-filesize" >&2
      failures=$((failures + 1))
    fi
    # The first number has a bit for each time that the range was split by half.
    # It grows with the splits, which are more when a single value has most of
    # the rows, but not with the range of the key
    if ls "${workdir}/${name}/" | grep -qE "^${src_db}\.${t}\.[0-9]{8,}\."; then
      echo "FAIL: ${name}: ${t} has file numbers too high for ${files} files" >&2
      failures=$((failures + 1))
    fi
    # The sizes depend on the estimations of EXPLAIN
    if [[ "${files}" -lt $((total / rows / 2)) || "${largest}" -gt $((rows * 3)) ]]; then
      echo "FAIL: ${name}: ${t} has ${files} files, the largest of ${largest} rows, with ${total} rows and --rows ${rows}" >&2
      failures=$((failures + 1))
    fi
  done
}

# check_order <name> <table> <data_files_order>: how the metadata says that the
# files of the table are numbered. myloader sorts them with it
check_order() {
  local name="$1" t="$2" expected="$3" order
  [[ -f "${workdir}/${name}/metadata" ]] || return
  order="$(awk -v section="[\`${src_db}\`.\`${t}\`]" '
    $0 == section { in_section = 1; next }
    /^\[/ { in_section = 0 }
    in_section && $1 == "data_files_order" { print $3 }' "${workdir}/${name}/metadata")"
  if [[ "${order}" != "${expected}" ]]; then
    echo "FAIL: ${name}: ${t} has data_files_order ${order:-not set} in the metadata, expected ${expected:-not set}" >&2
    failures=$((failures + 1))
  fi
}

# check_restore_order <name> <tables...>: myloader has to take the files of the
# tables in the order of their keys, whatever their data_files_order is. With
# one thread, the log has the order
check_restore_order() {
  local name="$1" t f files back
  shift
  local dump="${workdir}/${name}"
  [[ -f "${dump}/metadata" ]] || return
  if ! "${myloader_bin}" --defaults-file="${myloader_cnf}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o --threads 1 --verbose 3 \
    >"${dump}.order.log" 2>&1; then
    echo "FAIL: ${name}: myloader failed with one thread:" >&2
    tail -3 "${dump}.order.log" >&2
    failures=$((failures + 1))
    return
  fi
  for t in "$@"; do
    # The key of the first row of each file, and how many times it goes back
    read -r files back < <(
      grep -oE "from ${src_db}\.${t}\.[-0-9]+\.sql" "${dump}.order.log" | cut -d' ' -f2 | while read -r f; do
        grep -m 1 -oE '\((-?[0-9]+,)+"row-' "${dump}/${f}" | tr -d '("a-z' | sed 's/-$//'
      done | awk -F, '
        { n = split($0, key, ",") - 1
          for (i = 1; NR > 1 && i <= n; i++)
            if (key[i] + 0 != last[i] + 0) { if (key[i] + 0 < last[i] + 0) back++; break }
          for (i = 1; i <= n; i++) last[i] = key[i] }
        END { print NR, back + 0 }')
    # myloader can start before it has seen all the files: allow it to go back
    # twice. In the wrong order it goes back many more times
    if [[ "${files}" -lt 8 || "${back}" -gt 2 ]]; then
      echo "FAIL: ${name}: ${t} was restored from ${files} files, and the keys went back ${back} times" >&2
      failures=$((failures + 1))
    fi
    [[ "${COMPOSITE_PK_TEST_KEEP_WORKDIR:-0}" == "1" ]] && echo "${name}: ${t}: ${files} files, the keys went back ${back} times"
  done
}

run fixed-1000 --threads 8 --rows 1000
check_files fixed-1000 1000
for t in "${split[@]}" second_string; do check_order fixed-1000 "${t}" BITWISE; done
# Numbered by the values of the key
for t in single single_negative wide; do check_order fixed-1000 "${t}" SEQUENTIAL; done
check_restore_order fixed-1000 few hundreds negative skewed three above gaps mostly_one single single_negative wide
run fixed-5000 --threads 4 --rows 5000
check_files fixed-5000 5000
run fixed-one-thread --threads 1 --rows 1000
check_files fixed-one-thread 1000
# The chunks are dumped once all of them are assigned
run fixed-defer --threads 8 --rows 1000 --use-defer
check_files fixed-defer 1000
run fixed-csv --threads 4 --rows 1000 --format CSV
run fixed-split-string-pk --threads 4 --rows 1000 --split-string-pk
run single-column --threads 4 --rows 1000 --use-single-column
run dynamic --threads 8 --rows 500:1000:100000
for t in few single wide; do check_order dynamic "${t}" BITWISE; done
# check_first_select <name> <rows> <last key>: START of --rows=MIN:START:MAX is
# the size of the first SELECT, up to MAX. The first key is 0
check_first_select() {
  local name="$1" rows="$2" last="$3" where
  "${mydumper_bin}" --defaults-file="${defaults_file}" "${conn_args[@]}" -T "${src_db}.single" -o "${workdir}/${name}" \
    --threads 1 --rows "${rows}" --debug >"${workdir}/${name}.log" 2>&1
  where="$(grep -a -m 1 "WHERE in TJ" "${workdir}/${name}.log")"
  if [[ "${where}" != *"(0 <= \`a\` AND \`a\` <= ${last})"* ]]; then
    echo "FAIL: ${name}: with --rows ${rows} the first SELECT should end on ${last}: ${where:-not found}" >&2
    failures=$((failures + 1))
  fi
}
check_first_select start 100:5000:10000 4999
check_first_select start-over-max 100:5000:2000 1999
run default --threads 8
run not-split --threads 4 --rows 100000
check_order not-split single ""

if [[ "${failures}" -ne 0 ]]; then
  echo "composite PK test: ${failures} failure(s)" >&2
  exit 1
fi
echo "composite PK test passed"
