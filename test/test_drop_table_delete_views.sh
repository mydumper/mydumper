#!/bin/bash
#
# myloader --drop-table=DELETE does not delete through the views of the target: a
# DELETE on an updatable view removes the rows of the table behind it, which can
# be in a database that is not in the backup, or be already restored. On a view
# that is not updatable it failed.
#
# Usage: test/test_drop_table_delete_views.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# DROP_TABLE_DELETE_TEST_REQUIRE_DB and DROP_TABLE_DELETE_TEST_KEEP_WORKDIR.

test_name=drop-table-delete-views
env_prefix=DROP_TABLE_DELETE_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=drop_table_delete_db
other=drop_table_delete_other
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${other}'"

"${mysql_cmd[@]}" -e "
  SET NAMES utf8;
  DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db};
  DROP DATABASE IF EXISTS ${other}; CREATE DATABASE ${other};
  CREATE TABLE ${other}.t (id INT PRIMARY KEY);
  INSERT INTO ${other}.t VALUES (1), (2), (3);
  USE ${db};
  CREATE TABLE a (id INT PRIMARY KEY); INSERT INTO a VALUES (1), (2);
  CREATE TABLE b (id INT PRIMARY KEY); INSERT INTO b VALUES (1), (2);
  CREATE VIEW v_a AS SELECT id FROM a;
  CREATE VIEW v_b AS SELECT id FROM b;
  CREATE VIEW v_other AS SELECT id FROM ${other}.t;
  CREATE VIEW \`vñ\` AS SELECT id FROM ${other}.t" || exit 1

state() {
  "${mysql_cmd[@]}" -e "SET NAMES utf8; SELECT 'a', id FROM ${db}.a; SELECT 'b', id FROM ${db}.b; SELECT 'other', id FROM ${other}.t; SHOW FULL TABLES FROM ${db}"
}
state >"${workdir}/source.txt"

# check <label> <exit status>: the databases are as they were when they were dumped
check() {
  if [[ $2 -ne 0 ]]; then
    fail "$1" "myloader failed:"; show_log "${workdir}/$1.log"
  elif ! diff "${workdir}/source.txt" <(state) >"${workdir}/diff.txt"; then
    fail "$1" "the databases changed (< before, > after):"; sed 's/^/       /' "${workdir}/diff.txt"
  else
    ok "$1" "the tables are replaced and the tables behind the views keep their rows"
  fi
}

# dump <label> [mydumper options...]
dump() {
  local label=$1; shift
  "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -B "${db}" -o "${workdir}/${label}" "$@" \
    >"${workdir}/${label}.stream" 2>"${workdir}/${label}.log" ||
    { fail "${label}" "mydumper failed:"; show_log "${workdir}/${label}.log"; finish ""; }
}

dump directory_dump
dump stream_dump --stream
"${mysql_cmd[@]}" -e "INSERT INTO ${db}.a VALUES (3)"
run_myloader "${workdir}/directory.log" -d "${workdir}/directory_dump" --drop-table=DELETE
check directory $?

"${mysql_cmd[@]}" -e "REPLACE INTO ${other}.t VALUES (1), (2), (3); REPLACE INTO ${db}.a VALUES (3)"
run_myloader "${workdir}/stream.log" -d "${workdir}/stream_load" --drop-table=DELETE --stream <"${workdir}/stream_dump.stream"
check stream $?

"${mysql_cmd[@]}" -e "
  REPLACE INTO ${other}.t VALUES (1), (2), (3);
  CREATE VIEW ${db}.v_count AS SELECT COUNT(*) AS c FROM ${other}.t"
state >"${workdir}/source.txt"
dump not_updatable_dump
run_myloader "${workdir}/not_updatable.log" -d "${workdir}/not_updatable_dump" --drop-table=DELETE
check not_updatable $?

finish "--drop-table=DELETE does not delete through views"
