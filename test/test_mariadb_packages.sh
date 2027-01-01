#!/bin/bash
#
# --routines includes the PACKAGE and PACKAGE BODY of MariaDB, also when
# mydumper is built with the MySQL client library, which reads the version of
# MariaDB 10 as 5.5.5 (#2511):
#   - the packages are restored with their SQL_MODE, and they work;
#   - a database that has only packages is not skipped;
#   - packages that already exist are replaced.
#
# Usage: test/test_mariadb_packages.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# MARIADB_PACKAGES_TEST_REQUIRE_DB and MARIADB_PACKAGES_TEST_KEEP_WORKDIR.
# Skipped if the server has no packages.

test_name=mariadb-packages
env_prefix=MARIADB_PACKAGES_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=mariadb_packages_db
only=mariadb_packages_only
dst=mariadb_packages_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${only}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}; DROP DATABASE IF EXISTS ${only}; CREATE DATABASE ${only}" || exit 1
if ! "${mysql_cmd[@]}" "${only}" 2>"${workdir}/create.err" <<'SQL'; then
SET SQL_MODE=ORACLE;
DELIMITER //
CREATE PACKAGE alone AS FUNCTION one RETURN INT; END;//
CREATE PACKAGE BODY alone AS FUNCTION one RETURN INT AS BEGIN RETURN 1; END; END;//
SQL
  echo "Skipping ${test_name} test: no packages on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi

# a_second uses z_first, which is restored after it
"${mysql_cmd[@]}" "${db}" <<'SQL' || exit 1
CREATE TABLE t (id INT PRIMARY KEY);
INSERT INTO t VALUES (1);
CREATE PROCEDURE p_plain() SELECT 1;
SET SQL_MODE='ORACLE,STRICT_ALL_TABLES';
DELIMITER //
CREATE PACKAGE z_first AS
  FUNCTION vat(a INT) RETURN INT;
  PROCEDURE nothing;
END;//
CREATE PACKAGE BODY z_first AS
  rate INT := 2;
  FUNCTION vat(a INT) RETURN INT AS
  BEGIN
    RETURN a * rate;
  END;
  PROCEDURE nothing AS
  BEGIN
    NULL;
  END;
END;//
SET SQL_MODE=ORACLE//
CREATE PACKAGE a_second AS
  FUNCTION label(a INT) RETURN VARCHAR(20);
END;//
CREATE PACKAGE BODY a_second AS
  FUNCTION label(a INT) RETURN VARCHAR(20) AS
  BEGIN
    RETURN 'vat; ' || z_first.vat(a);
  END;
END;//
CREATE PACKAGE no_body AS
  FUNCTION later RETURN INT;
END;//
SQL

# packages <database>: the packages with their SQL_MODE and code. The spaces
# at the end of the lines are not compared, mydumper adds one to each line.
packages() {
  "${mysql_cmd[@]}" -e "
    SELECT ROUTINE_TYPE, ROUTINE_NAME, SQL_MODE, REGEXP_REPLACE(ROUTINE_DEFINITION, ' +\n', '\n')
    FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '$1' ORDER BY 1, 2"
}

packages "${db}" >"${workdir}/source.txt"
[[ $(wc -l <"${workdir}/source.txt") -eq 6 ]] || { fail setup "6 objects expected:"; cat "${workdir}/source.txt"; exit 1; }

dump="${workdir}/dump"
if ! run_mydumper "${workdir}/mydumper.log" -B "${db}" -o "${dump}" --routines; then
  fail dump "mydumper failed:"; show_log "${workdir}/mydumper.log"; exit 1
fi

# check_restore <label> <message> [myloader options...]
check_restore() {
  local label=$1 message=$2 result; shift 2
  if ! run_myloader "${workdir}/${label}.log" -d "${dump}" -B "${dst}" "$@"; then
    fail "${label}" "myloader failed:"; show_log "${workdir}/${label}.log"; return
  fi
  packages "${dst}" >"${workdir}/${label}.txt"
  if ! diff "${workdir}/source.txt" "${workdir}/${label}.txt" >"${workdir}/diff.txt"; then
    fail "${label}" "the packages changed (< source, > restored):"; sed 's/^/       /' "${workdir}/diff.txt"; return
  fi
  result=$("${mysql_cmd[@]}" "${dst}" -e "SET SQL_MODE=ORACLE; SELECT a_second.label(21)" 2>&1)
  if [[ "${result}" == "vat; 42" ]]; then
    ok "${label}" "${message}"
  else
    fail "${label}" "a_second.label(21) returned: ${result}"
  fi
}

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
check_restore restore "the packages are restored with their SQL_MODE"

"${mysql_cmd[@]}" "${dst}" <<'SQL' || exit 1
SET SQL_MODE=ORACLE;
DROP PACKAGE IF EXISTS z_first;
DELIMITER //
CREATE PACKAGE z_first AS FUNCTION old RETURN INT; END;//
CREATE PACKAGE BODY z_first AS FUNCTION old RETURN INT AS BEGIN RETURN 0; END; END;//
SQL
check_restore replace "packages that already exist are replaced" --drop-table

"${mysql_cmd[@]}" -e "DROP DATABASE ${dst}"
if run_mydumper "${workdir}/mydumper_only.log" -B "${only}" -o "${workdir}/dump_only" --routines &&
   run_myloader "${workdir}/myloader_only.log" -d "${workdir}/dump_only" -B "${dst}"; then
  if diff <(packages "${only}") <(packages "${dst}") >"${workdir}/diff.txt"; then
    ok only "a database with only packages is restored"
  else
    fail only "the packages changed (< source, > restored):"; sed 's/^/       /' "${workdir}/diff.txt"
  fi
else
  fail only "failed:"; show_log "${workdir}/mydumper_only.log"; show_log "${workdir}/myloader_only.log"
fi

finish "the packages of MariaDB are in the backup and restored"
