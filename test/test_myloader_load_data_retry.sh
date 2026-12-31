#!/bin/bash
#
# A LOAD DATA of a compressed file that fails is tried again, and it must read
# the file again: its FIFO had no command writing in it anymore, so myloader
# waited forever to open it.
#
# Usage: test/test_myloader_load_data_retry.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# LOAD_DATA_RETRY_TEST_REQUIRE_DB and LOAD_DATA_RETRY_TEST_KEEP_WORKDIR.

test_name=load-data-retry
env_prefix=LOAD_DATA_RETRY_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=load_data_retry_db
dst=load_data_retry_dst
rows=5000
on_exit "\"\${mysql_cmd[@]}\" -e 'SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

if [[ "$("${mysql_cmd[@]}" -e 'SELECT @@local_infile')" != 1 ]]; then
  echo "Skipping ${test_name} test: the server does not allow LOAD DATA LOCAL" >&2
  exit 0
fi

{
  echo "SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db};"
  echo "CREATE TABLE ${db}.t (id INT PRIMARY KEY, v VARCHAR(100));"
  echo "INSERT INTO ${db}.t VALUES (0, REPEAT('v', 100))"
  for i in $(seq 1 $((rows - 1))); do echo ",(${i}, REPEAT('v', 100))"; done
  echo ";"
} | "${mysql_cmd[@]}" || { echo "cannot create the source table" >&2; exit 1; }

if ! run_mydumper "${workdir}/dump.log" -B "${db}" -o "${workdir}/dump" --format=LOAD_DATA --compress=gzip; then
  fail "dump" "mydumper failed:"; show_log "${workdir}/dump.log"; finish ""
fi

# restore <label> <condition>: a trigger fails at the row 100 when <condition>.
# The exit status is in $status, 137 if it hangs, and the rows in $restored
restore() {
  "${mysql_cmd[@]}" <<SQL || { fail "$1" "cannot create ${dst}"; finish ""; }
SET lock_wait_timeout=10;
DROP DATABASE IF EXISTS ${dst};
CREATE DATABASE ${dst};
CREATE TABLE ${dst}.t (id INT PRIMARY KEY, v VARCHAR(100));
DELIMITER //
CREATE TRIGGER ${dst}.fails BEFORE INSERT ON ${dst}.t FOR EACH ROW
BEGIN
  IF NEW.id = 100 AND $2 THEN
    SET @failed = 1;
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'failed by the test';
  END IF;
END//
SQL
  timeout -s KILL 30 "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" \
    -v 3 -d "${workdir}/dump" -B "${dst}" --no-schemas >"${workdir}/$1.log" 2>&1
  status=$?
  restored=$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM ${dst}.t")
}

# @failed is of the session, which the second try shares
restore once "@failed IS NULL"
if ! grep -q "failed by the test" "${workdir}/once.log"; then
  fail once "the trigger did not fail, nothing was tested"; show_log "${workdir}/once.log"
elif [[ ${status} -eq 0 && ${restored} == "${rows}" ]]; then
  ok once "the second try restored the whole file"
else
  fail once "exit status ${status} and ${restored} of ${rows} rows"; show_log "${workdir}/once.log"
fi

restore always "TRUE"
if [[ ${status} -eq 0 || ${status} -eq 137 ]]; then
  fail always "exit status ${status} for a file that can not be restored"; show_log "${workdir}/always.log"
else
  ok always "myloader failed after the second try"
fi

finish "a LOAD DATA that is tried again reads its file again"
