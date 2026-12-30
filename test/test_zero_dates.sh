#!/bin/bash
#
# Dates like 2020-00-00, stored with another SQL_MODE, are restored as they are.
# The SQL_MODE of the backup has no strict mode, so with NO_ZERO_IN_DATE the
# restore replaced them with 0000-00-00 and myloader ended with exit status 0.
#   - with the SQL_MODE of the server;
#   - with NO_ZERO_IN_DATE and NO_ZERO_DATE, the only ones of the server;
#   - with TRADITIONAL, which includes both.
#
# Usage: test/test_zero_dates.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# ZERO_DATES_TEST_REQUIRE_DB and ZERO_DATES_TEST_KEEP_WORKDIR.
# Sets the global SQL_MODE, and sets it back at exit.

test_name=zero-dates
env_prefix=ZERO_DATES_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=zero_dates_db
dst=zero_dates_dst
global_sql_mode="$("${mysql_cmd[@]}" -e "SELECT @@GLOBAL.sql_mode")" || exit 1
on_exit "\"\${mysql_cmd[@]}\" -e \"SET GLOBAL sql_mode='${global_sql_mode}'\""
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "
  SET SQL_MODE='';
  DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db};
  CREATE TABLE ${db}.t (id INT PRIMARY KEY, d DATE NOT NULL DEFAULT '2000-00-00', dt DATETIME(3));
  INSERT INTO ${db}.t VALUES
    (1, '2020-00-00', '2020-01-00 10:11:12.345'),
    (2, '1985-06-00', '0000-00-00 00:00:00'),
    (3, '0000-00-00', NULL),
    (4, '2024-02-29', '2024-02-29 01:02:03')" || exit 1

rows() { "${mysql_cmd[@]}" -e "SELECT id, CAST(d AS CHAR), CAST(dt AS CHAR) FROM $1.t ORDER BY id; SHOW CREATE TABLE $1.t"; }
rows "${db}" >"${workdir}/source.txt"
[[ $(grep -cE '2020-00-00|1985-06-00' "${workdir}/source.txt") -eq 2 ]] ||
  { fail setup "the dates were not stored:"; cat "${workdir}/source.txt"; exit 1; }

# round_trip <label> <mydumper options...>
round_trip() {
  local label=$1; shift
  if ! run_mydumper "${workdir}/${label}.mydumper.log" -B "${db}" -o "${workdir}/${label}" "$@"; then
    fail "${label}" "mydumper failed:"; show_log "${workdir}/${label}.mydumper.log"; return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
  if ! run_myloader "${workdir}/${label}.myloader.log" -d "${workdir}/${label}" -B "${dst}"; then
    fail "${label}" "myloader failed:"; show_log "${workdir}/${label}.myloader.log"; return
  fi
  rows "${dst}" >"${workdir}/${label}.txt"
  if diff "${workdir}/source.txt" "${workdir}/${label}.txt" >"${workdir}/diff.txt"; then
    ok "${label}" "the dates are restored"
  else
    fail "${label}" "the table changed (< source, > restored):"; sed 's/^/       /' "${workdir}/diff.txt"
  fi
}

round_trip server
"${mysql_cmd[@]}" -e "SET GLOBAL sql_mode='NO_ZERO_IN_DATE,NO_ZERO_DATE'" || exit 1
round_trip no_zero
round_trip no_zero_compact --compact
"${mysql_cmd[@]}" -e "SET GLOBAL sql_mode='TRADITIONAL'" || exit 1
round_trip traditional

finish "dates with a zero part are restored as they are"
