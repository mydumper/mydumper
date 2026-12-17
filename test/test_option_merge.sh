#!/bin/bash
#
# --merge (#1192): mydumper dumps into an output directory that holds a
# previous backup, keeps its files and adds its metadata to the new one, so
# myloader restores both backups from the directory.
# Without --merge, mydumper refuses a directory that is not empty.
#
# Usage: test/test_option_merge.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# MERGE_TEST_REQUIRE_DB and MERGE_TEST_KEEP_WORKDIR.

test_name=merge
env_prefix=MERGE_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db1=merge_db1
db2=merge_db2
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db1}; DROP DATABASE IF EXISTS ${db2}'"

create_databases() {
  "${mysql_cmd[@]}" <<SQL
DROP DATABASE IF EXISTS ${db1};
DROP DATABASE IF EXISTS ${db2};
CREATE DATABASE ${db1};
CREATE DATABASE ${db2};
CREATE TABLE ${db1}.t1 (id INT PRIMARY KEY);
CREATE TABLE ${db2}.t2 (id INT PRIMARY KEY);
INSERT INTO ${db1}.t1 VALUES (1);
INSERT INTO ${db2}.t2 VALUES (1),(2);
SQL
}
create_databases || { echo "cannot create the source tables" >&2; exit 1; }

dump="${workdir}/dump"
if ! run_mydumper "${workdir}/first.log" -B "${db1}" -o "${dump}"; then
  fail first "mydumper failed:"; show_log "${workdir}/first.log"; exit 1
fi
cp "${dump}/metadata" "${workdir}/first_metadata"

# Without --merge the directory is refused, and the first backup is left as it is
if (run_mydumper "${workdir}/no_merge.log" -B "${db2}" -o "${dump}") 2>/dev/null; then
  fail no_option "mydumper dumped into a directory that is not empty without --merge"
elif grep -q "Directory is not empty" "${workdir}/no_merge.log"; then
  ok no_option "mydumper refuses a directory that is not empty without --merge"
else
  fail no_option "mydumper failed without saying the directory is not empty:"; show_log "${workdir}/no_merge.log"
fi
cmp -s "${dump}/metadata" "${workdir}/first_metadata" || fail no_option "the metadata of the first backup was changed"

if ! run_mydumper "${workdir}/merge.log" -B "${db2}" -o "${dump}" --merge; then
  fail merge "mydumper --merge failed:"; show_log "${workdir}/merge.log"
  finish ""
fi
for f in "${db1}.t1-schema.sql" "${db2}.t2-schema.sql" metadata; do
  [[ -f "${dump}/${f}" ]] || fail merge "${f} is missing after --merge"
done
[[ -e "${dump}/metadata.partial" ]] && fail merge "metadata.partial is left in the directory"
for section in "\`${db1}\`.\`t1\`" "\`${db2}\`.\`t2\`"; do
  grep -qF "[${section}]" "${dump}/metadata" || fail merge "the metadata has no [${section}] section"
done
ok merge "the directory has the files and the metadata of both backups"

# myloader restores the two backups
"${mysql_cmd[@]}" -e "DROP DATABASE ${db1}; DROP DATABASE ${db2}"
if run_myloader "${workdir}/myloader.log" -d "${dump}"; then
  rows=$("${mysql_cmd[@]}" -e "SELECT (SELECT COUNT(*) FROM ${db1}.t1), (SELECT COUNT(*) FROM ${db2}.t2)" 2>&1)
  if [[ "${rows}" == $'1\t2' ]]; then
    ok myloader "both backups are restored"
  else
    fail myloader "restored rows (t1, t2): ${rows}"
  fi
else
  fail myloader "myloader failed:"; show_log "${workdir}/myloader.log"
fi

finish "--merge adds a backup to the output directory"
