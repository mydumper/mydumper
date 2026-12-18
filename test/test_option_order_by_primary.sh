#!/bin/bash
#
# --order-by-primary (#1192): mydumper writes the rows sorted by the primary
# key, or by the unique key when the table has no primary key.
# The tables are MyISAM, whose rows are read in the order they were inserted,
# which is not the order of the keys, so the rows are sorted only by the option.
#
# Usage: test/test_option_order_by_primary.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# ORDER_BY_PRIMARY_TEST_REQUIRE_DB and ORDER_BY_PRIMARY_TEST_KEEP_WORKDIR.
# Skipped if the server has no MyISAM.

test_name=order-by-primary
env_prefix=ORDER_BY_PRIMARY_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=order_by_primary_db
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}'"

"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}"
engine=$("${mysql_cmd[@]}" -e "SELECT SUPPORT FROM information_schema.ENGINES WHERE ENGINE='MyISAM'")
if [[ "${engine}" != "YES" && "${engine}" != "DEFAULT" ]]; then
  echo "Skipping ${test_name} test: the server has no MyISAM" >&2
  exit 0
fi
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
CREATE TABLE ${db}.pk (id INT NOT NULL PRIMARY KEY, v CHAR(3)) ENGINE=MyISAM;
INSERT INTO ${db}.pk VALUES (3,'c'),(1,'a'),(2,'b');
CREATE TABLE ${db}.uk (u INT NOT NULL, v CHAR(3), UNIQUE KEY (u)) ENGINE=MyISAM;
INSERT INTO ${db}.uk VALUES (30,'c'),(10,'a'),(20,'b');
SQL

# keys <dump> <table>: the first value of each row of the data file
keys() { cat "$1/${db}.$2".*.sql | grep -v -- '-schema' | grep -oE '\(-?[0-9]+,' | tr -d '(,' | xargs; }

# MyISAM tables are not transactional: --trx-tables=0
dump="${workdir}/default"
if ! run_mydumper "${workdir}/default.log" -B "${db}" -o "${dump}" --trx-tables=0; then
  fail no_option "mydumper failed:"; show_log "${workdir}/default.log"; exit 1
fi
pk=$(keys "${dump}" pk); uk=$(keys "${dump}" uk)
if [[ "${pk}" == "3 1 2" && "${uk}" == "30 10 20" ]]; then
  ok no_option "the rows are in the order of insertion without --order-by-primary"
else
  fail no_option "the rows without --order-by-primary are pk: ${pk}, uk: ${uk}, expected 3 1 2 and 30 10 20"
fi

dump="${workdir}/ordered"
if ! run_mydumper "${workdir}/ordered.log" -B "${db}" -o "${dump}" --trx-tables=0 --order-by-primary; then
  fail option "mydumper --order-by-primary failed:"; show_log "${workdir}/ordered.log"
else
  pk=$(keys "${dump}" pk); uk=$(keys "${dump}" uk)
  if [[ "${pk}" == "1 2 3" ]]; then
    ok primary_key "the rows are sorted by the primary key"
  else
    fail primary_key "the rows are not sorted by the primary key: ${pk}"
  fi
  if [[ "${uk}" == "10 20 30" ]]; then
    ok unique_key "the rows are sorted by the unique key"
  else
    fail unique_key "the rows are not sorted by the unique key: ${uk}"
  fi
fi

finish "--order-by-primary sorts the rows by the primary key"
