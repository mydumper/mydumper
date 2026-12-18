#!/bin/bash
#
# --no-check-generated-fields (#1192): mydumper does not look for generated
# columns, so it dumps them as any other column, and warns about it.
#   - without the option the INSERT names the columns, without the generated
#     ones, and myloader restores the table;
#   - with the option the INSERT has the values of every column, the generated
#     ones too, and the warning is logged.
#
# Usage: test/test_option_no_check_generated_fields.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# NO_CHECK_GENERATED_FIELDS_TEST_REQUIRE_DB and NO_CHECK_GENERATED_FIELDS_TEST_KEEP_WORKDIR.
# Skipped if the server has no generated columns.

test_name=no-check-generated-fields
env_prefix=NO_CHECK_GENERATED_FIELDS_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=no_check_generated_fields_db
dst=no_check_generated_fields_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}"
if ! "${mysql_cmd[@]}" -e "CREATE TABLE ${db}.t (id INT PRIMARY KEY, a INT, s INT AS (a * 2) STORED, v INT AS (a + 1) VIRTUAL)" 2>"${workdir}/create.err"; then
  echo "Skipping ${test_name} test: no generated columns on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi
"${mysql_cmd[@]}" -e "INSERT INTO ${db}.t (id, a) VALUES (1, 10), (2, 20)" || exit 1

# inserts <dump>: the INSERT statements of the data file, on one line
inserts() { cat "$1/${db}".t.*.sql | grep -v '^/\*' | tr -d '\n'; }

warning="Queries related to generated fields are not going to be executed"

dump="${workdir}/default"
if ! run_mydumper "${workdir}/default.log" -B "${db}" -o "${dump}"; then
  fail no_option "mydumper failed:"; show_log "${workdir}/default.log"; exit 1
fi
statement=$(inserts "${dump}")
if [[ "${statement}" =~ \(.id.,.a.\)\ ?VALUES\ ?\(1,10\),\(2,20\) ]]; then
  ok no_option "the generated columns are not dumped: ${statement}"
else
  fail no_option "unexpected INSERT without the option: ${statement}"
fi
grep -q "${warning}" "${workdir}/default.log" && fail no_option "the warning is logged without the option"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
if run_myloader "${workdir}/myloader.log" -d "${dump}" -B "${dst}"; then
  rows=$("${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(CONCAT_WS(',', id, a, s, v) ORDER BY id SEPARATOR ' ') FROM ${dst}.t")
  if [[ "${rows}" == "1,10,20,11 2,20,40,21" ]]; then
    ok myloader "the table is restored with its generated columns"
  else
    fail myloader "restored rows: ${rows}"
  fi
else
  fail myloader "myloader failed:"; show_log "${workdir}/myloader.log"
fi

dump="${workdir}/no_check"
if ! run_mydumper "${workdir}/no_check.log" -B "${db}" -o "${dump}" --no-check-generated-fields; then
  fail option "mydumper --no-check-generated-fields failed:"; show_log "${workdir}/no_check.log"
else
  statement=$(inserts "${dump}")
  if [[ "${statement}" =~ VALUES\ ?\(1,10,20,11\),\(2,20,40,21\) ]]; then
    ok option "the generated columns are dumped: ${statement}"
  else
    fail option "the generated columns are not dumped with the option: ${statement}"
  fi
  if grep -q "${warning}" "${workdir}/no_check.log"; then
    ok option "the warning is logged"
  else
    fail option "no warning about the generated columns"
  fi
fi

finish "--no-check-generated-fields skips the generated columns check"
