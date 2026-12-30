#!/bin/bash
#
# Invisible columns: SELECT * does not return them and an INSERT without column
# list does not set them, so mydumper has to name the columns of these tables.
# Otherwise their values are lost without any error: the restored rows have NULL
# or the default of the column.
#   - every format, and --bulk-metadata-prefetch, restores the values of the
#     invisible columns;
#   - a table without invisible columns still has no column list;
#   - the key added by sql_generate_invisible_primary_key keeps its values;
#   - --no-check-generated-fields, which is about the generated columns, dumps
#     the values of the invisible ones too;
#   - --skip-invisible-columns does not dump them, whatever the other options,
#     and a table without generated columns has no column list. The restored
#     table still has the invisible columns, with NULL or their default;
#   - skip-invisible-columns in a table section, over the global value.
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

# stderr is not in the rows: the mysql of MariaDB writes warnings to it
rows_of() {
  case "$2" in
    t) "${mysql_cmd[@]}" -e "SELECT id, h, d, v FROM $1.t ORDER BY id" ;;
    g) "${mysql_cmd[@]}" -e "SELECT id, a, s FROM $1.g ORDER BY id" ;;
    plain) "${mysql_cmd[@]}" -e "SELECT id, a FROM $1.plain ORDER BY id" ;;
    gipk) "${mysql_cmd[@]}" -e "SELECT my_row_id, a FROM $1.gipk ORDER BY my_row_id" ;;
  esac | tr '\t\n' ', '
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

# The generated columns are not in the column list of g: it can be restored
check no_check_generated --no-check-generated-fields

# insert_of <label> <table>: the INSERT statements of the table, on one line
insert_of() { cat "${workdir}/$1/${db}.$2".*.sql | grep -v '^/\*' | tr -d '\n`'; }

# expect_insert <label> <table> <text>
expect_insert() {
  local statement; statement=$(insert_of "$1" "$2")
  if [[ "${statement// /}" == *"${3// /}"* ]]; then
    ok "$1" "$2: ${statement}"
  else
    fail "$1" "$2: '${statement}' does not have '$3'"
  fi
}

# expect_rows <label> <table> <rows of the restored table>
expect_rows() {
  local restored; restored=$(rows_of "${dst}" "$2")
  if [[ "${restored}" == "$3" ]]; then
    ok "$1" "$2: ${restored}"
  else
    fail "$1" "$2: '${restored}' was restored instead of '$3'"
  fi
}

# dump_restore <label> [mydumper options...]
dump_restore() {
  local label=$1 dump="${workdir}/$1"; shift
  if ! run_mydumper "${dump}.log" -B "${db}" -o "${dump}" "$@"; then
    fail "${label}" "mydumper failed:"; show_log "${dump}.log"; return 1
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
  if ! run_myloader "${dump}.load.log" -d "${dump}" -B "${dst}"; then
    fail "${label}" "myloader failed:"; show_log "${dump}.load.log"; return 1
  fi
}

# h is restored as NULL and d as its default: the columns are in the table, and
# their values are not in the dump
skipped_t="1,NULL,7,2 2,NULL,7,3 "
skipped_g="1,NULL,NULL "
expect_skipped_rows() {
  expect_rows "$1" t "${skipped_t}"
  expect_rows "$1" g "${skipped_g}"
  expect_rows "$1" plain "$(rows_of "${db}" plain)"
}

for options in "" --bulk-metadata-prefetch --no-check-generated-fields; do
  label="skip${options//-/_}"
  if dump_restore "${label}" --skip-invisible-columns ${options}; then
    expect_insert "${label}" t "INTO t VALUES(1,2),(2,3)"
    expect_insert "${label}" plain "INTO plain VALUES(1,10)"
    [[ "${options}" == "--no-check-generated-fields" ]] || expect_insert "${label}" g "INTO g (id) VALUES(1)"
    [[ "${tables}" == *gipk* ]] && expect_insert "${label}" gipk "INTO gipk VALUES(5),(7)"
    expect_skipped_rows "${label}"
  fi
done

if dump_restore skip_complete_insert --skip-invisible-columns --complete-insert; then
  expect_insert skip_complete_insert t "INTO t (id,v) VALUES(1,2),(2,3)"
  expect_skipped_rows skip_complete_insert
fi
if [[ "${local_infile}" == "1" ]] && dump_restore skip_load_data --skip-invisible-columns --format LOAD_DATA; then
  expect_skipped_rows skip_load_data
fi

# Per table: the last --defaults-file wins over the empty one of run_mydumper
printf '[`%s`.`t`]\nskip-invisible-columns = 1\n' "${db}" >"${workdir}/table_on.cnf"
printf '[mydumper]\nskip-invisible-columns = 1\n[`%s`.`t`]\nskip-invisible-columns = 0\n' "${db}" >"${workdir}/table_off.cnf"
if dump_restore table_on --defaults-file="${workdir}/table_on.cnf"; then
  expect_insert table_on t "INTO t VALUES(1,2),(2,3)"
  expect_rows table_on t "${skipped_t}"
  expect_rows table_on g "$(rows_of "${db}" g)"
fi
if dump_restore table_off --defaults-file="${workdir}/table_off.cnf"; then
  expect_insert table_off t "INTO t (id,h,d,v) VALUES(1,42,43,2),(2,NULL,NULL,3)"
  expect_rows table_off t "$(rows_of "${db}" t)"
  expect_rows table_off g "${skipped_g}"
fi

# The columns of a table with a backtick in its name are found too
"${mysql_cmd[@]}" -e "CREATE TABLE ${db}.\`b\`\`t\` (id INT PRIMARY KEY, h INT INVISIBLE, s INT AS (id * 2) STORED); INSERT INTO ${db}.\`b\`\`t\` (id, h) VALUES (1, 42)" || exit 1
if dump_restore backtick; then
  restored=$("${mysql_cmd[@]}" -e "SELECT id, h, s FROM ${dst}.\`b\`\`t\`" | tr '\t' ',')
  if [[ "${restored}" == "1,42,2" ]]; then
    ok backtick "b\`t: ${restored}"
  else
    fail backtick "b\`t: '${restored}' was restored instead of '1,42,2'"
  fi
fi

# Without its invisible column, only_generated has nothing to insert
if "${mysql_cmd[@]}" -e "CREATE TABLE ${db}.only_generated (a INT INVISIBLE, s INT AS (a * 2) STORED); INSERT INTO ${db}.only_generated (a) VALUES (4)" &&
    dump_restore only_generated --skip-invisible-columns; then
  expect_insert only_generated only_generated "INTO only_generated (a) VALUES(4)"
  if grep -q 'The invisible columns of .*only_generated are dumped' "${workdir}/only_generated.log"; then
    ok only_generated "the warning is logged"
  else
    fail only_generated "no warning about the invisible columns that are dumped"
  fi
fi

finish "the values of invisible columns are dumped and restored"
