#!/bin/bash
#
# --ignore-engines leaves out the tables of the engines of the list, and only
# them: mydumper stopped at the first one, so the tables and views after it were
# not in the backup and mydumper ended with exit status 0.
#
# Usage: test/test_ignore_engines.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# IGNORE_ENGINES_TEST_REQUIRE_DB and IGNORE_ENGINES_TEST_KEEP_WORKDIR.

test_name=ignore-engines
env_prefix=IGNORE_ENGINES_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=ignore_engines_db
dst=ignore_engines_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

"${mysql_cmd[@]}" -e "
  DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}; USE ${db};
  CREATE TABLE a_innodb (id INT PRIMARY KEY) ENGINE=InnoDB;
  CREATE TABLE b_memory (id INT PRIMARY KEY) ENGINE=MEMORY;
  CREATE TABLE c_innodb (id INT PRIMARY KEY) ENGINE=InnoDB;
  CREATE TABLE d_myisam (id INT PRIMARY KEY) ENGINE=MyISAM;
  CREATE TABLE e_innodb (id INT PRIMARY KEY) ENGINE=InnoDB;
  CREATE VIEW f_view AS SELECT id FROM e_innodb;
  INSERT INTO a_innodb VALUES (1); INSERT INTO c_innodb VALUES (1); INSERT INTO e_innodb VALUES (1)" || exit 1

# check <label> <engines> <tables and views expected>
check() {
  local label=$1 engines=$2 expected=$3 restored
  if ! run_mydumper "${workdir}/${label}.mydumper.log" -B "${db}" -o "${workdir}/${label}" --ignore-engines "${engines}" --trx-tables=0; then
    fail "${label}" "mydumper failed:"; show_log "${workdir}/${label}.mydumper.log"; return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
  if ! run_myloader "${workdir}/${label}.myloader.log" -d "${workdir}/${label}" -B "${dst}"; then
    fail "${label}" "myloader failed:"; show_log "${workdir}/${label}.myloader.log"; return
  fi
  restored=$("${mysql_cmd[@]}" -e "SHOW TABLES FROM ${dst}" | xargs)
  if [[ "${restored}" == "${expected}" ]]; then
    ok "${label}" "restored: ${restored}"
  else
    fail "${label}" "restored: ${restored}, expected: ${expected}"
  fi
}

check one_engine MEMORY "a_innodb c_innodb d_myisam e_innodb f_view"
check two_engines MEMORY,MyISAM "a_innodb c_innodb e_innodb f_view"

finish "--ignore-engines only leaves out the tables of its engines"
