#!/bin/bash
#
# Triggers, procedures, functions and events keep the SQL_MODE they were created
# with, and events their TIME_ZONE too. They are not part of the CREATE
# statement: without them the objects are restored with the SQL_MODE of the
# backup, which has no STRICT_TRANS_TABLES, and the events run at another time.
#   - the SQL_MODE and TIME_ZONE of every object are restored;
#   - a procedure in strict mode still rejects an invalid value;
#   - objects that only parse in their own SQL_MODE are restored;
#   - myloader --ignore-set skips these SET statements.
#
# Usage: test/test_object_sql_mode.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# OBJECT_SQL_MODE_TEST_REQUIRE_DB and OBJECT_SQL_MODE_TEST_KEEP_WORKDIR.
# Skipped if the server has no stored procedures.

test_name=object-sql-mode
env_prefix=OBJECT_SQL_MODE_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=object_sql_mode_db
dst=object_sql_mode_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}; CREATE TABLE ${db}.t (id INT PRIMARY KEY, a TINYINT)" || exit 1
if ! "${mysql_cmd[@]}" -e "CREATE PROCEDURE ${db}.probe() SELECT 1; DROP PROCEDURE ${db}.probe" 2>"${workdir}/create.err"; then
  echo "Skipping ${test_name} test: no stored procedures on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi

"${mysql_cmd[@]}" "${db}" <<'SQL' || exit 1
DELIMITER //
SET SQL_MODE='STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'//
CREATE PROCEDURE p_strict() BEGIN INSERT INTO t VALUES (1, 1000); END//
CREATE FUNCTION f_strict() RETURNS INT DETERMINISTIC BEGIN RETURN 1; END//
CREATE TRIGGER t_strict BEFORE INSERT ON t FOR EACH ROW BEGIN SET @a = NEW.a; END//
SET SQL_MODE=''//
CREATE PROCEDURE p_empty() BEGIN SELECT 1; END//
SET SQL_MODE='PIPES_AS_CONCAT'//
CREATE FUNCTION f_pipes() RETURNS VARCHAR(10) DETERMINISTIC BEGIN RETURN 'a' || 'b'; END//
SET SQL_MODE='ANSI_QUOTES'//
CREATE PROCEDURE p_quotes() BEGIN SELECT "a" FROM "t"; END//
SET SQL_MODE='NO_BACKSLASH_ESCAPES'//
CREATE PROCEDURE p_backslash() BEGIN SELECT 'a\'; SELECT 'b'; END//
CREATE TRIGGER t_backslash BEFORE UPDATE ON t FOR EACH ROW BEGIN SET @a = 'a\'; SET @b = 'b'; END//
SET SQL_MODE='STRICT_ALL_TABLES'//
SET TIME_ZONE='+05:30'//
CREATE EVENT e_zone ON SCHEDULE EVERY 1 DAY STARTS '2037-01-01 02:30:00' DISABLE DO BEGIN SELECT 1; END//
SET TIME_ZONE='SYSTEM'//
CREATE EVENT e_system ON SCHEDULE EVERY 1 DAY STARTS '2037-01-01 02:30:00' DISABLE DO BEGIN SELECT 1; END//
SQL

# objects <database>: one line per object with its SQL_MODE, and the time of the events
objects() {
  "${mysql_cmd[@]}" -e "
    SELECT ROUTINE_NAME, SQL_MODE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '$1' ORDER BY 1;
    SELECT TRIGGER_NAME, SQL_MODE FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = '$1' ORDER BY 1;
    SELECT EVENT_NAME, SQL_MODE, TIME_ZONE, STARTS FROM information_schema.EVENTS WHERE EVENT_SCHEMA = '$1' ORDER BY 1"
}

objects "${db}" >"${workdir}/source.txt"
[[ $(wc -l <"${workdir}/source.txt") -eq 10 ]] || { fail setup "10 objects expected:"; cat "${workdir}/source.txt"; exit 1; }

dump="${workdir}/dump"
if ! run_mydumper "${workdir}/mydumper.log" -B "${db}" -o "${dump}" --triggers --routines --events; then
  fail dump "mydumper failed:"; show_log "${workdir}/mydumper.log"; exit 1
fi

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
if run_myloader "${workdir}/myloader.log" -d "${dump}" -B "${dst}"; then
  ok restore "every object is restored"
else
  fail restore "myloader failed:"; show_log "${workdir}/myloader.log"
fi
objects "${dst}" >"${workdir}/restored.txt"
if diff "${workdir}/source.txt" "${workdir}/restored.txt" >"${workdir}/diff.txt"; then
  ok sql_mode "the SQL_MODE of the objects and the TIME_ZONE of the events are restored"
else
  fail sql_mode "the objects changed (< source, > restored):"; sed 's/^/       /' "${workdir}/diff.txt"
fi

result=$("${mysql_cmd[@]}" -e "CALL ${dst}.p_strict()" 2>&1)
if [[ "${result}" == *"Out of range value"* ]]; then
  ok strict "the restored procedure rejects an invalid value"
else
  fail strict "the restored procedure stored $("${mysql_cmd[@]}" -e "SELECT a FROM ${dst}.t") instead of rejecting 1000: ${result}"
fi
# Without stderr: the client of MariaDB can write warnings to it
result=$("${mysql_cmd[@]}" -e "SELECT ${dst}.f_pipes()" 2>"${workdir}/pipes.err")
if [[ "${result}" == "ab" ]]; then
  ok pipes "'a' || 'b' is still ab"
else
  fail pipes "'a' || 'b' is now ${result:-$(tail -1 "${workdir}/pipes.err")}"
fi

# Only the objects that parse in any SQL_MODE, as they are created with the one of the session
"${mysql_cmd[@]}" -e "DROP PROCEDURE ${db}.p_quotes; DROP PROCEDURE ${db}.p_backslash; DROP TRIGGER ${db}.t_backslash; DROP DATABASE IF EXISTS ${dst}"
if run_mydumper "${workdir}/mydumper2.log" -B "${db}" -o "${workdir}/dump2" --triggers --routines --events &&
   run_myloader "${workdir}/myloader2.log" -d "${workdir}/dump2" -B "${dst}" --ignore-set=SQL_MODE,TIME_ZONE; then
  different=$(diff <(objects "${db}") <(objects "${dst}") | grep -c '^>')
  modes=$(objects "${dst}" | cut -f2 | sort -u | wc -l)
  if [[ "${different}" -gt 0 && "${modes}" -eq 1 ]]; then
    ok ignore_set "--ignore-set skips the SET statements of the objects"
  else
    fail ignore_set "the SQL_MODE was set with --ignore-set:"; objects "${dst}" | sed 's/^/       /'
  fi
else
  fail ignore_set "failed:"; show_log "${workdir}/mydumper2.log"; show_log "${workdir}/myloader2.log"
fi

finish "triggers, routines and events keep their SQL_MODE and TIME_ZONE"
