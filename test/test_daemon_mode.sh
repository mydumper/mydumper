#!/bin/bash
#
# Issue #2025: mydumper --daemon takes a snapshot every --snapshot-interval
# minutes, keeps going between them, and stops cleanly on SIGTERM.
#
#  - mydumper --daemon --snapshot-interval 1 --snapshot-count N dumps a small
#    database. The command returns at once (the daemon forks) and the daemon
#    is found by its unique output directory.
#  - After each of the N snapshots (one at once, then one a minute): the
#    daemon is alive, <outputdir>/last_dump points to the snapshot just taken,
#    and that snapshot is a complete dump: metadata ending with
#    "# Finished dump at:", no metadata.partial*, the schema files and the
#    rows of every table.
#  - Between two snapshots it gets SIGTERM: it must exit within
#    DAEMON_TEST_EXIT_TIMEOUT seconds (default 15), without starting another
#    snapshot: every snapshot directory is still complete, last_dump is
#    unchanged, nothing is half written, and the log has no cancelled dump
#    and no error.
#
# It lasts about N-1 minutes (default N=3), so ctest runs it only when asked:
#   MYDUMPER_SLOW_TESTS=1 ctest -L slow --output-on-failure
# or directly:
#   MYSQL_HOST=... MYSQL_TCP_PORT=... test/test_daemon_mode.sh ./mydumper
# ctest runs it with DAEMON_TEST_UNDER_CTEST=1: then, without
# MYDUMPER_SLOW_TESTS=1, it exits DAEMON_TEST_SKIP_CODE (77, which ctest
# reports as skipped; CMake before 3.9 sets 0, as it has no SKIP_RETURN_CODE).
#
# Usage: test/test_daemon_mode.sh <mydumper>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless DAEMON_TEST_REQUIRE_DB=1. DAEMON_TEST_SNAPSHOTS sets N (2 or more).
# DAEMON_TEST_KEEP_WORKDIR=1 keeps the work directory. Linux only (/proc).

set -uo pipefail

mydumper_bin="${1:-./mydumper}"

if [[ "${DAEMON_TEST_UNDER_CTEST:-0}" == "1" && "${MYDUMPER_SLOW_TESTS:-0}" != "1" ]]; then
  echo "Skipping daemon mode test: it takes minutes; set MYDUMPER_SLOW_TESTS=1 to run it" >&2
  exit "${DAEMON_TEST_SKIP_CODE:-77}"
fi

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
snapshots="${DAEMON_TEST_SNAPSHOTS:-3}"
exit_timeout="${DAEMON_TEST_EXIT_TIMEOUT:-15}"

if [[ -n "${mysql_password}" ]]; then
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

# Not "mydumper_...": mydumper masks such names in its file names.
db="daemon_test_2025"

[[ -x "${mydumper_bin}" ]] || { echo "not executable: ${mydumper_bin}" >&2; exit 1; }
[[ "${snapshots}" -ge 2 ]] || { echo "DAEMON_TEST_SNAPSHOTS must be 2 or more" >&2; exit 1; }
[[ -d /proc/self ]] || { echo "Skipping daemon mode test: needs /proc" >&2; exit 0; }

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping daemon mode test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${DAEMON_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

mydumper_abs="$(cd "$(dirname "${mydumper_bin}")" && pwd)/$(basename "${mydumper_bin}")"
workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-daemon.XXXXXX")"
outdir="${workdir}/out"
log="${workdir}/mydumper.log"
daemon_pid=""

cleanup() {
  if [[ -n "${daemon_pid}" ]] && kill -0 "${daemon_pid}" 2>/dev/null; then
    kill -KILL "${daemon_pid}" 2>/dev/null
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${db}\`" >/dev/null 2>&1
  if [[ "${DAEMON_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Work directory kept: ${workdir}"
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  if [[ -f "${log}" ]]; then
    echo "--- mydumper log (last 30 lines) ---" >&2
    tail -n 30 "${log}" >&2
  fi
  [[ -d "${outdir}" ]] && ls -lR "${outdir}" >&2
  exit 1
}

# The daemon: the mydumper process whose command line has our output
# directory, which mktemp made unique.
find_daemon() {
  local p cmdline
  for p in /proc/[0-9]*; do
    cmdline="$(tr '\0' ' ' < "${p}/cmdline" 2>/dev/null)" || continue
    if [[ "${cmdline}" == "${mydumper_abs} "*"--outputdir ${outdir} "* ]]; then
      echo "${p#/proc/}"
      return 0
    fi
  done
  return 1
}

finished_dumps() {
  local count
  count="$(grep -c "Finished dump at:" "${log}" 2>/dev/null)"
  echo "${count:-0}"
}

# check_snapshot <dir>: a complete dump of ${db}.
check_snapshot() {
  local dir="$1" f
  [[ -d "${dir}" ]] || fail "snapshot ${dir} does not exist"
  [[ -f "${dir}/metadata" ]] || fail "snapshot ${dir} has no metadata"
  [[ "$(tail -n 1 "${dir}/metadata")" == "# Finished dump at:"* ]] \
    || fail "snapshot ${dir}: metadata does not end with '# Finished dump at:'"
  for f in "${dir}"/metadata.partial*; do
    [[ -e "${f}" ]] && fail "snapshot ${dir} has ${f##*/}: half written"
  done
  for f in "${db}-schema-create.sql" "${db}.daemon_t1-schema.sql" "${db}.daemon_t2-schema.sql"; do
    [[ -s "${dir}/${f}" ]] || fail "snapshot ${dir} has no ${f}"
  done
  # Every row of every table.
  for row in row-1 row-2 row-3 other-1 other-2; do
    grep -qF -- "${row}" "${dir}/${db}".daemon_t*.sql 2>/dev/null \
      || fail "snapshot ${dir} lacks the row ${row}"
  done
}

# An empty defaults file: /etc/mydumper.cnf must not change what is tested.
: > "${workdir}/empty.cnf"

"${mysql_cmd[@]}" -e "
  DROP DATABASE IF EXISTS \`${db}\`;
  CREATE DATABASE \`${db}\`;
  CREATE TABLE \`${db}\`.daemon_t1 (id INT PRIMARY KEY, v VARCHAR(32));
  CREATE TABLE \`${db}\`.daemon_t2 (id INT PRIMARY KEY, v VARCHAR(32));
  INSERT INTO \`${db}\`.daemon_t1 VALUES (1,'row-1'),(2,'row-2'),(3,'row-3');
  INSERT INTO \`${db}\`.daemon_t2 VALUES (1,'other-1'),(2,'other-2');" || fail "cannot create ${db}"

start=${SECONDS}
"${mydumper_abs}" --defaults-file="${workdir}/empty.cnf" \
  --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}" \
  ${mysql_password:+--password "${mysql_password}"} \
  --database "${db}" --outputdir "${outdir}" --threads 2 --verbose 3 --logfile "${log}" \
  --daemon --snapshot-interval 1 --snapshot-count "${snapshots}" \
  > "${workdir}/stdout.log" 2>&1
launch_status=$?
[[ "${launch_status}" == "0" ]] || fail "mydumper --daemon returned ${launch_status}: $(cat "${workdir}/stdout.log")"

for _ in $(seq 1 50); do
  daemon_pid="$(find_daemon)" && break
  sleep 0.1
done
[[ -n "${daemon_pid}" ]] || fail "no daemon process left running"
echo "Daemon pid ${daemon_pid}; waiting for ${snapshots} snapshots, one a minute"

for n in $(seq 1 "${snapshots}"); do
  # Snapshot n starts at about (n-1) minutes.
  deadline=$((start + (n - 1) * 60 + 60))
  while [[ "$(finished_dumps)" -lt "${n}" ]]; do
    kill -0 "${daemon_pid}" 2>/dev/null || fail "the daemon died before snapshot ${n}"
    [[ ${SECONDS} -lt ${deadline} ]] || fail "snapshot ${n} not finished after $((SECONDS - start))s"
    sleep 1
  done
  # The symlink is switched right after the dump ends.
  sleep 1
  kill -0 "${daemon_pid}" 2>/dev/null || fail "the daemon died after snapshot ${n}"
  target="$(readlink "${outdir}/last_dump")" || fail "no last_dump symlink after snapshot ${n}"
  [[ "${target}" == "$((n - 1))" ]] || fail "after snapshot ${n} last_dump points to '${target}', expected $((n - 1))"
  check_snapshot "${outdir}/${target}"
  echo "Snapshot ${n} complete in ${outdir}/${target} after $((SECONDS - start))s"
done

# Every snapshot is still complete: taking one does not damage the others.
for n in $(seq 0 $((snapshots - 1))); do
  check_snapshot "${outdir}/${n}"
done

# SIGTERM between two snapshots.
last_before="$(readlink "${outdir}/last_dump")"
kill -TERM "${daemon_pid}"
waited=0
while kill -0 "${daemon_pid}" 2>/dev/null; do
  [[ ${waited} -lt $((exit_timeout * 10)) ]] \
    || fail "the daemon is still running ${exit_timeout}s after SIGTERM"
  sleep 0.1
  waited=$((waited + 1))
done
echo "Daemon exited $((waited / 10)).$((waited % 10))s after SIGTERM"
daemon_pid=""

[[ "$(finished_dumps)" == "${snapshots}" ]] || fail "a dump ended after SIGTERM"
[[ "$(grep -c "Started dump at:" "${log}")" == "${snapshots}" ]] \
  || fail "a snapshot was started after SIGTERM"
[[ "$(readlink "${outdir}/last_dump")" == "${last_before}" ]] || fail "last_dump changed after SIGTERM"
for n in $(seq 0 $((snapshots - 1))); do
  check_snapshot "${outdir}/${n}"
done
if grep -E "Dump cancelled|CRITICAL|\[ERROR\]" "${log}" >&2; then
  fail "the log has a cancelled dump or an error"
fi

echo "Daemon mode test passed: ${snapshots} complete snapshots, clean exit on SIGTERM"
exit 0
