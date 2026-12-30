#!/bin/bash
#
# Invisible columns: SELECT * does not return them and an INSERT without column
# list does not set them, so mydumper has to name the columns of these tables.
# Otherwise their values are lost without any error: the restored rows have NULL
# or the default of the column.
#   - every format, and --bulk-metadata-prefetch, restores the values of the
#     invisible columns;
#   - a table without invisible columns still has no column list;
#   - the key added by sql_generate_invisible_primary_key keeps its values.
#
# Usage: test/test_invisible_columns.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# INVISIBLE_COLUMNS_TEST_REQUIRE_DB and INVISIBLE_COLUMNS_TEST_KEEP_WORKDIR.
# Skipped if the server has no invisible columns (MySQL 8.0.23, MariaDB 10.3).

test_name=invisible-columns
env_prefix=INVISIBLE_COLUMNS_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=invisible_columns_db
dst=invisible_columns_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}" || exit 1
if ! "${mysql_cmd[@]}" -e "CREATE TABLE ${db}.t (id INT PRIMARY KEY, h INT INVISIBLE, d INT INVISIBLE DEFAULT 7, v INT)" 2>"${workdir}/create.err"; then
  echo "Skipping ${test_name} test: no invisible columns on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi
"${mysql_cmd[@]}" -e "INSERT INTO ${db}.t (id, h, d, v) VALUES (1, 42, 43, 2), (2, NULL, NULL, 3);
  CREATE TABLE ${db}.g (id INT PRIMARY KEY, a INT INVISIBLE, s INT AS (a * 2) STORED INVISIBLE);
  INSERT INTO ${db}.g (id, a) VALUES (1, 10);
  CREATE TABLE ${db}.plain (id INT PRIMARY KEY, a INT); INSERT INTO ${db}.plain VALUES (1, 10)" || exit 1

# The deleted row leaves a gap in the generated key, which a new key would not have
tables="t g plain"
if "${mysql_cmd[@]}" -e "SET SESSION sql_generate_invisible_primary_key = ON; CREATE TABLE ${db}.gipk (a INT);
  INSERT INTO ${db}.gipk VALUES (5), (6), (7); DELETE FROM ${db}.gipk WHERE a = 6" 2>/dev/null; then
  tables+=" gipk"
fi

rows_of() {
  case "$2" in
    t) "${mysql_cmd[@]}" -e "SELECT id, h, d, v FROM $1.t ORDER BY id" ;;
    g) "${mysql_cmd[@]}" -e "SELECT id, a, s FROM $1.g ORDER BY id" ;;
    plain) "${mysql_cmd[@]}" -e "SELECT id, a FROM $1.plain ORDER BY id" ;;
    gipk) "${mysql_cmd[@]}" -e "SELECT my_row_id, a FROM $1.gipk ORDER BY my_row_id" ;;
  esac 2>&1 | tr '\t\n' ', '
}

# LOAD DATA LOCAL needs local_infile on the server
local_infile=$("${mysql_cmd[@]}" -e "SELECT @@GLOBAL.local_infile")

# check <label> [mydumper options...]
check() {
  local label=$1 dump="${workdir}/$1" table expected restored; shift
  if ! run_mydumper "${dump}.log" -B "${db}" -o "${dump}" "$@"; then
    fail "${label}" "mydumper failed:"; show_log "${dump}.log"; return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
  if ! run_myloader "${dump}.load.log" -d "${dump}" -B "${dst}"; then
    fail "${label}" "myloader failed:"; show_log "${dump}.load.log"; return
  fi
  for table in ${tables}; do
    expected=$(rows_of "${db}" "${table}")
    restored=$(rows_of "${dst}" "${table}")
    if [[ -n "${expected}" && "${restored}" == "${expected}" ]]; then
      ok "${label}" "${table}: ${restored}"
    else
      fail "${label}" "${table}: '${restored}' was restored instead of '${expected}'"
    fi
  done
}

check insert
check prefetch --bulk-metadata-prefetch
if [[ "${local_infile}" == "1" ]]; then
  check load_data --format LOAD_DATA
  check csv --format CSV
else
  echo "local_infile is off: LOAD_DATA and CSV are not tested"
fi

if grep -Eq 'INTO .plain. VALUES' "${workdir}"/insert/${db}.plain.*.sql; then
  ok plain "no column list without invisible columns"
else
  fail plain "the INSERT of a table without invisible columns changed: $(grep INSERT "${workdir}"/insert/${db}.plain.*.sql)"
fi

finish "the values of invisible columns are dumped and restored"
