#!/bin/bash
#
# Shared setup of the option tests (issue #1192), sourced by test/test_option_*.sh
# after they set:
#   test_name  short name, used in the messages and in the workdir name
#   env_prefix prefix of the environment variables of the test
#
# It reads the binaries from $1 and $2, connects with $MYSQL_HOST,
# $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD (127.0.0.1:3306, root, no
# password) and exits 0 when the server is unreachable, unless
# <env_prefix>_REQUIRE_DB=1. <env_prefix>_KEEP_WORKDIR=1 keeps the dumps and logs.
#
# mydumper and myloader read an empty --defaults-file, so that the compiled
# default config file (/etc/mydumper.cnf) does not change what is tested.
#
# It gives:
#   mysql_cmd       mysql client array, --batch --skip-column-names
#   workdir         temporary directory, removed at exit
#   run_mydumper <log> [options...]   mydumper with the connection options
#   run_myloader <log> [options...]   myloader with the connection options
#   fail <label> <message>, ok <label> <message>, finish <success message>
#   on_exit <command>  a command to run at exit, before the workdir is removed

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

require_db_var="${env_prefix}_REQUIRE_DB"
keep_workdir_var="${env_prefix}_KEEP_WORKDIR"

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping ${test_name} test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${!require_db_var:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/${test_name}.XXXXXX")"
: >"${workdir}/empty.cnf"
exit_commands=()
on_exit() { exit_commands+=("$1"); }
cleanup() {
  local c
  for c in "${exit_commands[@]}"; do
    eval "${c}" >/dev/null 2>&1
  done
  if [[ "${!keep_workdir_var:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

run_mydumper() {
  local log=$1; shift
  "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -v 3 "$@" >"${log}" 2>&1
}
run_myloader() {
  local log=$1; shift
  "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -v 3 "$@" >"${log}" 2>&1
}

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }
ok() { echo "ok   [$1] $2"; }
# show_log <log>: the errors of a log, indented, after a FAIL
show_log() { { grep -E 'CRITICAL|ERROR' "$1" || tail -3 "$1"; } | head -3 | sed 's/^/       /'; }
finish() {
  if [[ ${failures} -ne 0 ]]; then
    echo "${failures} check(s) failed" >&2
    exit 1
  fi
  echo "$1"
}
