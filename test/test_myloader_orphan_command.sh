#!/bin/bash
#
# A myloader that fails must not leave a decompression command behind. The child
# that starts it waits for a reader of its FIFO: it waited forever once myloader
# had ended, with the connections of myloader still open. The locks of their
# transactions blocked any later DROP DATABASE or backup.
#
# Usage: test/test_myloader_orphan_command.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# ORPHAN_COMMAND_TEST_REQUIRE_DB and ORPHAN_COMMAND_TEST_KEEP_WORKDIR.

test_name=orphan-command
env_prefix=ORPHAN_COMMAND_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=orphan_command_db
dst=orphan_command_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"
# A command left behind ends when its FIFO, in the workdir, is read
release_commands() { find "${workdir}" -type p -exec timeout 2 cat {} + >/dev/null 2>&1; }

{
  echo "SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db};"
  echo "CREATE TABLE ${db}.t (id INT PRIMARY KEY, v VARCHAR(100));"
  echo "INSERT INTO ${db}.t VALUES (0, REPEAT('v', 100))"
  for i in $(seq 1 4999); do echo ",(${i}, REPEAT('v', 100))"; done
  echo ";"
} | "${mysql_cmd[@]}" || { echo "cannot create the source table" >&2; exit 1; }

if ! run_mydumper "${workdir}/dump.log" -B "${db}" -o "${workdir}/dump" --format=LOAD_DATA --compress=gzip; then
  fail "dump" "mydumper failed:"; show_log "${workdir}/dump.log"; finish ""
fi

# The table does not exist, so every LOAD DATA fails before it reads its FIFO
for try in 1 2 3; do
  "${mysql_cmd[@]}" -e "SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${dst}; CREATE DATABASE ${dst}" ||
    { fail "try ${try}" "cannot create ${dst}"; break; }
  # The output only ends when all the processes that write in it have ended
  {
    TMPDIR="${workdir}" timeout -s KILL 30 "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" \
      "${conn_args[@]}" -v 3 -t 4 -d "${workdir}/dump" -B "${dst}" --no-schemas 2>&1
    echo $? >"${workdir}/status"
  } | timeout 40 cat >"${workdir}/load.log"
  left=${PIPESTATUS[1]}
  status=$(cat "${workdir}/status")
  if [[ ${status} -eq 0 || ${status} -eq 137 ]]; then
    fail "try ${try}" "exit status ${status} without the table"; show_log "${workdir}/load.log"
  elif [[ ${left} -ne 0 ]]; then
    fail "try ${try}" "myloader ended and one of its commands did not"; release_commands; break
  else
    ok "try ${try}" "myloader failed and nothing of it is left"
  fi
done

finish "a myloader that fails leaves no command behind"
