#!/bin/bash
#
# -e, --build-empty-files (#1192): mydumper writes the data file of an empty
# table, which it removes without the option, and myloader restores the dump.
#
# Usage: test/test_option_build_empty_files.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# BUILD_EMPTY_FILES_TEST_REQUIRE_DB and BUILD_EMPTY_FILES_TEST_KEEP_WORKDIR.

test_name=build-empty-files
env_prefix=BUILD_EMPTY_FILES_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=build_empty_files_db
dst=build_empty_files_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS ${db};
CREATE DATABASE ${db};
CREATE TABLE ${db}.empty_t (id INT PRIMARY KEY);
CREATE TABLE ${db}.full_t (id INT PRIMARY KEY);
INSERT INTO ${db}.full_t VALUES (1),(2);
SQL

# data_files <dump> <table>: the data files of a table, without its schema
data_files() { (cd "$1" && ls -- "${db}.$2".*.sql 2>/dev/null) | grep -v -- '-schema' | xargs; }

dump="${workdir}/default"
if ! run_mydumper "${workdir}/default.log" -B "${db}" -o "${dump}"; then
  fail no_option "mydumper failed:"; show_log "${workdir}/default.log"; exit 1
fi
files=$(data_files "${dump}" empty_t)
if [[ -z "${files}" ]]; then
  ok no_option "no data file for the empty table without --build-empty-files"
else
  fail no_option "data file of the empty table without --build-empty-files: ${files}"
fi

for option in --build-empty-files -e; do
  label="mydumper ${option}"
  dump="${workdir}/dump${option}"
  if ! run_mydumper "${workdir}/mydumper${option}.log" -B "${db}" -o "${dump}" "${option}"; then
    fail "${label}" "mydumper failed:"; show_log "${workdir}/mydumper${option}.log"; continue
  fi
  files=$(data_files "${dump}" empty_t)
  if [[ -n "${files}" ]]; then
    ok "${label}" "the empty table has a data file: ${files}"
  else
    fail "${label}" "no data file for the empty table"
  fi
  [[ -n "$(data_files "${dump}" full_t)" ]] || fail "${label}" "no data file for the table with rows"
done

# myloader restores a dump with an empty data file
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
if run_myloader "${workdir}/myloader.log" -d "${workdir}/dump-e" -B "${dst}"; then
  rows=$("${mysql_cmd[@]}" -e "SELECT (SELECT COUNT(*) FROM ${dst}.empty_t), (SELECT COUNT(*) FROM ${dst}.full_t)")
  if [[ "${rows}" == $'0\t2' ]]; then
    ok myloader "the dump with the empty file is restored"
  else
    fail myloader "restored rows (empty_t, full_t): ${rows}"
  fi
else
  fail myloader "myloader failed on the dump with the empty file:"; show_log "${workdir}/myloader.log"
fi

finish "--build-empty-files writes the data files of the empty tables"
