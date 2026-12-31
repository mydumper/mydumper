#!/bin/bash
#
# mydumper and myloader must fail when a command that writes or reads a file
# fails (#2486): the --compress and --exec-per-thread commands. Before, both
# ended with exit status 0 with a part of the rows missing.
#
# Usage: test/test_command_exit_status.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# COMMAND_EXIT_STATUS_TEST_REQUIRE_DB and COMMAND_EXIT_STATUS_TEST_KEEP_WORKDIR.

test_name=command-exit-status
env_prefix=COMMAND_EXIT_STATUS_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=command_exit_status_db
dst=command_exit_status_dst
rows=5000
on_exit "\"\${mysql_cmd[@]}\" -e 'SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

# The data is larger than a pipe holds (64KB): mydumper waited forever for a
# command that ended without reading it
{
  echo "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db};"
  echo "CREATE TABLE ${db}.t (id INT PRIMARY KEY, v VARCHAR(100));"
  echo "INSERT INTO ${db}.t VALUES (0, REPEAT('v', 100))"
  for i in $(seq 1 $((rows - 1))); do echo ",(${i}, REPEAT('v', 100))"; done
  echo ";"
} | "${mysql_cmd[@]}" || { echo "cannot create the source table" >&2; exit 1; }

# command <name> <line>: an executable script
command() { printf '#!/bin/bash\n%s\n' "$2" >"${workdir}/$1"; chmod +x "${workdir}/$1"; }
command works 'exec gzip -c'
command fails 'cat >/dev/null; exit 42'
command killed 'cat >/dev/null; kill -KILL $$'
command ends_at_once 'exit 3'

# try <binary> <log> [options...]: a run that hangs is killed, exit status 137
try() {
  local bin=$1 log=$2; shift 2
  timeout -s KILL 30 "${bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -v 3 "$@" >"${log}" 2>&1
}

# must_fail <label> <exit status> <log> <text in the log>
must_fail() {
  if [[ $2 -eq 0 ]]; then
    fail "$1" "exit status 0"
  elif [[ $2 -eq 137 ]]; then
    fail "$1" "it did not end"
  elif ! grep -q -- "$4" "$3"; then
    fail "$1" "no '$4' in the log:"; show_log "$3"
  else
    ok "$1" "it failed: $4"
  fi
}

for c in "fails:exit status 42" "killed:killed by signal 9" "ends_at_once:Broken pipe"; do
  name=${c%%:*}
  log="${workdir}/dump_${name}.log"
  try "${mydumper_bin}" "${log}" -B "${db}" -o "${workdir}/dump_${name}" \
    --exec-per-thread="${workdir}/${name}" --exec-per-thread-extension=.gz
  must_fail "mydumper, command ${name}" $? "${log}" "${c#*:}"
done

# restore <label> <dump>: the exit status is in $status and the rows in $restored
restore() {
  "${mysql_cmd[@]}" -e "SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${dst}"
  try "${myloader_bin}" "${workdir}/$1.log" -d "$2" -B "${dst}"
  status=$?
  restored=$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM ${dst}.t" 2>/dev/null)
}

for format in INSERT LOAD_DATA; do
  dump="${workdir}/${format}"
  if ! try "${mydumper_bin}" "${dump}.dump.log" -B "${db}" -o "${dump}" --format="${format}" \
    --exec-per-thread="${workdir}/works" --exec-per-thread-extension=.gz; then
    fail "${format}" "mydumper failed with a command that works:"; show_log "${dump}.dump.log"; continue
  fi
  restore "${format}_whole" "${dump}"
  if [[ ${status} -eq 0 && ${restored} == "${rows}" ]]; then
    ok "${format}" "a whole dump is restored"
  elif [[ ${format} == LOAD_DATA ]] && grep -qiE 'local_infile|local data|not allowed' "${workdir}/${format}_whole.log"; then
    echo "Skipping LOAD_DATA: the server does not allow it"; continue
  else
    fail "${format}" "exit status ${status} and ${restored} rows for a whole dump"; show_log "${workdir}/${format}_whole.log"
  fi

  data=$({ ls "${dump}/${db}".t.0*.dat.gz || ls "${dump}/${db}".t.0*.sql.gz; } 2>/dev/null | head -1)
  truncate -s $(($(stat -c %s "${data}") / 2)) "${data}"
  restore "${format}_cut" "${dump}"
  must_fail "${format}, file cut short" "${status}" "${workdir}/${format}_cut.log" "$(basename "${data}") failed"
done

finish "mydumper and myloader fail when a command of a file fails"
