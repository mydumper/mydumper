#!/bin/bash
#
# -O, --omit-from-file (#1192): the database.table entries of the file, and the
# databases of its database entries, are neither dumped by mydumper nor
# restored by myloader. The file is applied before --regex.
#
# Usage: test/test_option_omit_from_file.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# OMIT_FROM_FILE_TEST_REQUIRE_DB and OMIT_FROM_FILE_TEST_KEEP_WORKDIR.

test_name=omit-from-file
env_prefix=OMIT_FROM_FILE_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=omit_from_file_db
db_omitted=omit_from_file_db_omitted
dst=omit_from_file_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${db_omitted}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS ${db};
DROP DATABASE IF EXISTS ${db_omitted};
CREATE DATABASE ${db};
CREATE DATABASE ${db_omitted};
CREATE TABLE ${db}.kept (id INT PRIMARY KEY);
CREATE TABLE ${db}.omitted (id INT PRIMARY KEY);
CREATE TABLE ${db_omitted}.t (id INT PRIMARY KEY);
INSERT INTO ${db}.kept VALUES (1);
INSERT INTO ${db}.omitted VALUES (1);
INSERT INTO ${db_omitted}.t VALUES (1);
SQL

# tables_in <dump>: the tables of the two databases with a schema file in a dump
tables_in() {
  (cd "$1" && ls -- *-schema.sql 2>/dev/null) | grep -E "^(${db}|${db_omitted})\." | sed 's/-schema.sql$//' | sort | xargs
}

printf '%s\n' "${db}.omitted" "${db_omitted}" >"${workdir}/omit.txt"
regex="^(${db}|${db_omitted})\."

# Without the option both databases are dumped
full="${workdir}/full"
if ! run_mydumper "${workdir}/full.log" --regex "${regex}" -o "${full}"; then
  fail no_option "mydumper failed:"; show_log "${workdir}/full.log"; exit 1
fi
tables=$(tables_in "${full}")
if [[ "${tables}" == "${db}.kept ${db}.omitted ${db_omitted}.t" ]]; then
  ok no_option "every table is dumped without --omit-from-file"
else
  fail no_option "dumped without --omit-from-file: ${tables}"
fi

# mydumper: the table and the database of the file are not dumped
for option in --omit-from-file -O; do
  dump="${workdir}/dump${option}"
  if ! run_mydumper "${workdir}/mydumper${option}.log" --regex "${regex}" -o "${dump}" "${option}" "${workdir}/omit.txt"; then
    fail "mydumper ${option}" "mydumper failed:"; show_log "${workdir}/mydumper${option}.log"; continue
  fi
  tables=$(tables_in "${dump}")
  if [[ "${tables}" == "${db}.kept" ]]; then
    ok "mydumper ${option}" "only ${db}.kept is dumped"
  else
    fail "mydumper ${option}" "dumped: ${tables}, expected ${db}.kept"
  fi
  ls "${dump}" | grep -q "^${db_omitted}" && fail "mydumper ${option}" "a file of ${db_omitted} was written"
done

# myloader: the omitted table of the full dump is not restored
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
if ! run_myloader "${workdir}/myloader.log" -d "${full}" -s "${db}" -B "${dst}" -O "${workdir}/omit.txt"; then
  fail myloader "myloader failed:"; show_log "${workdir}/myloader.log"
else
  tables=$("${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(TABLE_NAME ORDER BY TABLE_NAME SEPARATOR ' ') FROM information_schema.TABLES WHERE TABLE_SCHEMA='${dst}'")
  if [[ "${tables}" == "kept" ]]; then
    ok myloader "only kept is restored"
  else
    fail myloader "restored: ${tables}, expected kept"
  fi
fi

finish "--omit-from-file skips the tables and databases of the file"
