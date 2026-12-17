#!/bin/bash
#
# -Y, --all-tablespaces (#1192): mydumper writes the CREATE TABLESPACE of the
# general tablespaces in all-schema-create-tablespace.sql, a file it does not
# write without the option. myloader does not import that file: it is imported
# by hand, and then myloader restores the tables into their tablespaces.
# Two tablespaces are tested: one with the default block size, and one with
# FILE_BLOCK_SIZE=8192, which holds compressed tables only.
# The restore fails until #2461 is fixed: mydumper writes the filesystem block
# size as FILE_BLOCK_SIZE.
#
# Usage: test/test_option_all_tablespaces.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# ALL_TABLESPACES_TEST_REQUIRE_DB and ALL_TABLESPACES_TEST_KEEP_WORKDIR.
# Skipped if the server has no InnoDB general tablespaces (MySQL 5.7 and 8).

test_name=all-tablespaces
env_prefix=ALL_TABLESPACES_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=all_tablespaces_db
ts=all_tablespaces_ts
ts_zip=all_tablespaces_ts_zip
drop_all="DROP DATABASE IF EXISTS ${db}; DROP TABLESPACE ${ts}; DROP TABLESPACE ${ts_zip};"
on_exit "\"\${mysql_cmd[@]}\" -f -e '${drop_all}'"

"${mysql_cmd[@]}" -f -e "${drop_all}" >/dev/null 2>&1
if ! "${mysql_cmd[@]}" -e "CREATE TABLESPACE ${ts} ADD DATAFILE '${ts}.ibd' ENGINE=InnoDB" 2>"${workdir}/create.err"; then
  echo "Skipping ${test_name} test: no general tablespaces on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
CREATE TABLESPACE ${ts_zip} ADD DATAFILE '${ts_zip}.ibd' FILE_BLOCK_SIZE = 8192 ENGINE=InnoDB;
CREATE DATABASE ${db};
CREATE TABLE ${db}.t (id INT PRIMARY KEY) TABLESPACE ${ts} ENGINE=InnoDB;
CREATE TABLE ${db}.t_zip (id INT PRIMARY KEY) TABLESPACE ${ts_zip} ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8 ENGINE=InnoDB;
INSERT INTO ${db}.t VALUES (1),(2);
INSERT INTO ${db}.t_zip VALUES (1),(2),(3);
SQL

tablespace_file=all-schema-create-tablespace.sql

dump="${workdir}/default"
if ! run_mydumper "${workdir}/default.log" -B "${db}" -o "${dump}"; then
  fail no_option "mydumper failed:"; show_log "${workdir}/default.log"; exit 1
fi
if [[ -e "${dump}/${tablespace_file}" ]]; then
  fail no_option "${tablespace_file} is written without --all-tablespaces"
else
  ok no_option "no ${tablespace_file} without --all-tablespaces"
fi

for option in --all-tablespaces -Y; do
  label="mydumper ${option}"
  dump="${workdir}/dump${option}"
  if ! run_mydumper "${workdir}/mydumper${option}.log" -B "${db}" -o "${dump}" "${option}"; then
    fail "${label}" "mydumper failed:"; show_log "${workdir}/mydumper${option}.log"; continue
  fi
  if [[ ! -f "${dump}/${tablespace_file}" ]]; then
    fail "${label}" "no ${tablespace_file}"; continue
  fi
  for name in "${ts}" "${ts_zip}"; do
    if grep -qE "^CREATE TABLESPACE .${name}. ADD DATAFILE '([^']*/)?${name}.ibd'" "${dump}/${tablespace_file}"; then
      ok "${label}" "${tablespace_file} creates ${name}"
    else
      fail "${label}" "${tablespace_file} does not create ${name}:"
      grep -v '^/\*' "${dump}/${tablespace_file}" | sed 's/^/       /'
    fi
  done
done

# Import the CREATE TABLESPACE of the test by hand, the server may have others,
# and restore the tables into them
dump="${workdir}/dump-Y"
"${mysql_cmd[@]}" -f -e "${drop_all}" >/dev/null 2>&1
grep -E "^CREATE TABLESPACE .(${ts}|${ts_zip})." "${dump}/${tablespace_file}" >"${workdir}/tablespaces.sql"
if ! "${mysql_cmd[@]}" <"${workdir}/tablespaces.sql" 2>"${workdir}/import.err"; then
  fail import "the CREATE TABLESPACE of ${tablespace_file} failed: $(cat "${workdir}/import.err")"
fi
if run_myloader "${workdir}/myloader.log" -d "${dump}"; then
  placed=$("${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(CONCAT(t.NAME, '@', s.NAME) ORDER BY t.NAME SEPARATOR ' ')
           FROM information_schema.INNODB_TABLES t JOIN information_schema.INNODB_TABLESPACES s USING (SPACE)
           WHERE t.NAME LIKE '${db}/%'" 2>/dev/null ||
           "${mysql_cmd[@]}" -e "SELECT GROUP_CONCAT(CONCAT(t.NAME, '@', s.NAME) ORDER BY t.NAME SEPARATOR ' ')
           FROM information_schema.INNODB_SYS_TABLES t JOIN information_schema.INNODB_SYS_TABLESPACES s USING (SPACE)
           WHERE t.NAME LIKE '${db}/%'")
  rows=$("${mysql_cmd[@]}" -e "SELECT (SELECT COUNT(*) FROM ${db}.t), (SELECT COUNT(*) FROM ${db}.t_zip)")
  if [[ "${placed}" == "${db}/t@${ts} ${db}/t_zip@${ts_zip}" && "${rows}" == $'2\t3' ]]; then
    ok myloader "the tables are restored into their tablespaces"
  else
    fail myloader "restored tables@tablespaces: ${placed}, rows (t, t_zip): ${rows}"
  fi
else
  fail myloader "myloader failed to restore the tables into the tablespaces of ${tablespace_file}:"
  show_log "${workdir}/myloader.log"
  sed 's/^/       /' "${workdir}/tablespaces.sql"
fi

finish "--all-tablespaces dumps the general tablespaces"
