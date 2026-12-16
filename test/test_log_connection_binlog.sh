#!/bin/bash
#
# Issue #2296: the log has the connection settings and the binary log
# coordinates of the backup.
#
# With --stream the metadata file is deleted once it is sent, so the binary log
# coordinates must also be in the log, and they must be there at the default
# verbosity. The connection line must never show the password.
#
#  - mydumper --stream | myloader --stream, both at the default verbosity and
#    with --logfile, as a user with a password.
#  - mydumper log: "Connection: host=... port=... user=... protocol=...
#    ssl-mode=... ssl=... password=yes", "Server: <product> <version>" and,
#    when the binary log is on, "Written master status: binlog file: '...'
#    position: N GTID set: '...'" with the values of the metadata. When the
#    server is a replica, "Written slave status: ..." too.
#  - On a replica, given by LOG_CONNECTION_TEST_REPLICA_PORT (and
#    LOG_CONNECTION_TEST_REPLICA_HOST, default $MYSQL_HOST), both the source
#    and the replica coordinates: without --replica-data the SQL thread is not
#    stopped, and the replica's source coordinates are logged ("Replica status
#    (SQL thread not stopped ...)") and written to the metadata as a commented
#    "# [replication]" block that myloader ignores; with it they are a
#    [replication] section and logged as "Written slave status". Nothing is
#    written to the replica, but --replica-data stops and restarts its SQL
#    thread, as in any such dump. Before MySQL 5.7 the replica status needs
#    --replica-data. Without it, the log line and the block say how far the
#    coordinates can be trusted, from the lock mode: "consistent: no, NO_LOCK
#    does not block the replica commits" with --sync-thread-lock-mode NO_LOCK,
#    "consistent: yes" or "GTID set only" (multi-threaded replica) with FTWRL.
#  - myloader log: the Connection and Server lines.
#  - The password is in no log and in no stderr.
#  - --verbose 0 still writes none of them.
#
# Usage: test/test_log_connection_binlog.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless LOG_CONNECTION_TEST_REQUIRE_DB=1. LOG_CONNECTION_TEST_KEEP_WORKDIR=1
# keeps the logs.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

if [[ -n "${mysql_password}" ]]; then
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

src_db="mydumper_log_connection_src"
dst_db="mydumper_log_connection_dst"
test_user="mydumper_log_2296"
test_password="Log2296_$(date +%s)_${RANDOM}${RANDOM}"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping log connection test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${LOG_CONNECTION_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-log-connection.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;
                        DROP USER IF EXISTS '${test_user}'@'%';" >/dev/null 2>&1
  if [[ "${LOG_CONNECTION_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Work directory kept: ${workdir}"
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

failures=0
fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}
pass() {
  echo "ok: $*"
}

# expect_line <file> <description> <extended regex>
expect_line() {
  if grep -Eq -- "$3" "$1"; then
    pass "$2"
  else
    fail "$2: no line matching /$3/ in $1"
    sed 's/^/    /' "$1" >&2
  fi
}

# expect_no_line <file> <description> <fixed string>
expect_no_line() {
  if grep -Fq -- "$3" "$1"; then
    fail "$2: found '$3' in $1"
  else
    pass "$2"
  fi
}

if ! "${mysql_cmd[@]}" -e "
    DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;
    CREATE DATABASE \`${src_db}\`;
    CREATE TABLE \`${src_db}\`.t (id INT PRIMARY KEY, v VARCHAR(10));
    INSERT INTO \`${src_db}\`.t VALUES (1,'a'),(2,'b');
    DROP USER IF EXISTS '${test_user}'@'%';
    CREATE USER '${test_user}'@'%' IDENTIFIED BY '${test_password}';
    GRANT ALL ON *.* TO '${test_user}'@'%';"; then
  echo "FAIL: cannot set up the test database and user" >&2
  exit 1
fi

server_version="$("${mysql_cmd[@]}" -e "SELECT VERSION()")"
log_bin="$("${mysql_cmd[@]}" -e "SELECT @@log_bin" 2>/dev/null || echo 0)"
is_replica=0
if [[ -n "$("${mysql_cmd[@]}" -e "SHOW REPLICA STATUS" 2>/dev/null || "${mysql_cmd[@]}" -e "SHOW SLAVE STATUS" 2>/dev/null)" ]]; then
  is_replica=1
fi

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${test_user}" --password "${test_password}")

dump_log="${workdir}/mydumper.log"
load_log="${workdir}/myloader.log"
dump_err="${workdir}/mydumper.err"
load_err="${workdir}/myloader.err"

# 1. mydumper --stream | myloader --stream at the default verbosity.
"${mydumper_bin}" "${conn_args[@]}" --database "${src_db}" --threads 2 --replica-data \
  --outputdir "${workdir}/dump" --stream --logfile "${dump_log}" 2>"${dump_err}" |
  "${myloader_bin}" "${conn_args[@]}" --database "${dst_db}" --threads 2 \
  --directory "${workdir}/load" --stream --logfile "${load_log}" 2>"${load_err}"
statuses=("${PIPESTATUS[@]}")
[[ "${statuses[0]}" == "0" ]] || fail "mydumper exited with ${statuses[0]}: $(cat "${dump_err}")"
[[ "${statuses[1]}" == "0" ]] || fail "myloader exited with ${statuses[1]}: $(cat "${load_err}")"

rows="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${dst_db}\`.t" 2>/dev/null)"
[[ "${rows}" == "2" ]] && pass "stream restore loaded the rows" || fail "restored rows: '${rows}', expected 2"

ere_escape() { printf '%s' "$1" | sed 's/[][\.*^$+?(){}|/]/\\&/g'; }
host_re="$(ere_escape "${mysql_host}")"
version_re="$(ere_escape "${server_version}")"
connection_re="Connection: host=${host_re} port=${mysql_port} user=${test_user} protocol=TCP/IP( ssl-mode=[^ ]+)? ssl=[^ ]+ password=yes$"

expect_line "${dump_log}" "mydumper logs the connection settings" "\[INFO\] - ${connection_re}"
expect_line "${dump_log}" "mydumper logs the server version" "\[INFO\] - Server: .+ ${version_re}$"
expect_line "${load_log}" "myloader logs the connection settings" "\[INFO\] - ${connection_re}"
expect_line "${load_log}" "myloader logs the server version" "\[INFO\] - Server: .+ ${version_re}$"

if [[ "${log_bin}" == "1" ]]; then
  expect_line "${dump_log}" "mydumper logs the binary log coordinates" \
    "\[INFO\] - Written master status: binlog file: '[^']+' position: [0-9]+ GTID set: '[^']*'$"
  # They are the ones of the metadata, which myloader received in the stream.
  logged_file="$(sed -nE "s/.*Written master status: binlog file: '([^']+)' position: ([0-9]+) .*/\1/p" "${dump_log}")"
  logged_pos="$(sed -nE "s/.*Written master status: binlog file: '([^']+)' position: ([0-9]+) .*/\2/p" "${dump_log}")"
  if [[ -n "${logged_file}" && -n "${logged_pos}" ]]; then
    current_file="$("${mysql_cmd[@]}" -e "SHOW BINARY LOGS" 2>/dev/null | awk '{print $1}' | grep -Fxc -- "${logged_file}")"
    [[ "${current_file}" == "1" ]] && pass "logged binlog file '${logged_file}' exists on the server" \
      || fail "logged binlog file '${logged_file}' is not in SHOW BINARY LOGS"
  fi
  if [[ "$("${mysql_cmd[@]}" -e "SELECT @@gtid_mode" 2>/dev/null)" == "ON" ]]; then
    expect_line "${dump_log}" "mydumper logs the GTID set" "Written master status: .* GTID set: '[^']+'$"
  fi
else
  echo "skip: binary log disabled, no master status to log"
fi

if [[ "${is_replica}" == "1" ]]; then
  expect_line "${dump_log}" "mydumper logs the replica's source coordinates" \
    "\[INFO\] - Written slave status: channel: '[^']*' source host: [^ ]+ source binlog file: '[^']*' position: [0-9]+ GTID set: '[^']*'$"
else
  echo "skip: server is not a replica, no slave status to log"
fi

for f in "${dump_log}" "${load_log}" "${dump_err}" "${load_err}"; do
  expect_no_line "${f}" "no password in $(basename "${f}")" "${test_password}"
done

# 2. On a replica: the source and the replica coordinates.
replica_port="${LOG_CONNECTION_TEST_REPLICA_PORT:-}"
if [[ -n "${replica_port}" ]]; then
  replica_host="${LOG_CONNECTION_TEST_REPLICA_HOST:-${mysql_host}}"
  replica_cmd=(mysql --protocol=tcp --host "${replica_host}" --port "${replica_port}" --user "${mysql_user}"
               --batch --skip-column-names)
  if [[ -z "$("${replica_cmd[@]}" -e "SHOW REPLICA STATUS" 2>/dev/null || "${replica_cmd[@]}" -e "SHOW SLAVE STATUS" 2>/dev/null)" ]]; then
    fail "${replica_host}:${replica_port} is not a replica"
  else
    replica_log_bin="$("${replica_cmd[@]}" -e "SELECT @@log_bin" 2>/dev/null || echo 0)"
    # The admin user: the test user and database may not have replicated.
    replica_args=(--host "${replica_host}" --port "${replica_port}" --user "${mysql_user}")
    [[ -n "${mysql_password}" ]] && replica_args+=(--password "${mysql_password}")
    for replica_data in no yes; do
      replica_log="${workdir}/mydumper-replica-${replica_data}.log"
      extra=()
      [[ "${replica_data}" == "yes" ]] && extra=(--replica-data)
      "${mydumper_bin}" "${replica_args[@]}" --tables-list mysql.db --trx-tables 0 --threads 2 "${extra[@]}" \
        --outputdir "${workdir}/dump-replica-${replica_data}" --logfile "${replica_log}" 2>/dev/null ||
        fail "mydumper on the replica (--replica-data ${replica_data}) failed: $(cat "${replica_log}")"
      if [[ "${replica_log_bin}" == "1" ]]; then
        expect_line "${replica_log}" "replica, --replica-data ${replica_data}: source coordinates logged" \
          "\[INFO\] - Written master status: binlog file: '[^']+' position: [0-9]+ GTID set: '[^']*'$"
      fi
      if [[ "${replica_data}" == "yes" ]]; then
        expect_line "${replica_log}" "replica, --replica-data: replica coordinates written and logged" \
          "\[INFO\] - Written slave status: channel: '[^']*' source host: [^ ]+ source binlog file: '[^']*' position: [0-9]+ GTID set: '[^']*'$"
        grep -q '^\[replication' "${workdir}/dump-replica-yes/metadata" &&
          pass "replica, --replica-data: [replication] in the metadata" ||
          fail "replica, --replica-data: no [replication] section in the metadata"
      else
        expect_line "${replica_log}" "replica, no --replica-data: replica coordinates logged" \
          "\[INFO\] - Replica status \(SQL thread not stopped, consistent: (yes|no|GTID set only|dumped tables only), [^()]+\): channel: '[^']*' source host: [^ ]+ source binlog file: '[^']*' position: [0-9]+ GTID set: '[^']*'$"
        expect_line "${workdir}/dump-replica-no/metadata" "replica, no --replica-data: commented replica status in the metadata" \
          "^# \[replication[^]]*\]$"
        expect_line "${workdir}/dump-replica-no/metadata" "replica, no --replica-data: consistency in the metadata" \
          "^# Replica SQL thread not stopped, consistent: "
        grep -q '^\[replication' "${workdir}/dump-replica-no/metadata" &&
          fail "replica, no --replica-data: a [replication] section myloader would use" ||
          pass "replica, no --replica-data: no [replication] section for myloader"
      fi
    done
    # The consistency label follows the lock mode.
    for mode in NO_LOCK FTWRL; do
      mode_log="${workdir}/mydumper-replica-${mode}.log"
      "${mydumper_bin}" "${replica_args[@]}" --tables-list mysql.db --trx-tables 0 --threads 2 \
        --sync-thread-lock-mode "${mode}" \
        --outputdir "${workdir}/dump-replica-${mode}" --logfile "${mode_log}" 2>/dev/null ||
        fail "mydumper on the replica (--sync-thread-lock-mode ${mode}) failed: $(cat "${mode_log}")"
    done
    expect_line "${workdir}/mydumper-replica-NO_LOCK.log" "replica, NO_LOCK: not consistent" \
      "Replica status \(SQL thread not stopped, consistent: no, NO_LOCK does not block the replica commits; use --replica-data for exact coordinates\)"
    expect_line "${workdir}/mydumper-replica-FTWRL.log" "replica, FTWRL: consistent (GTID set only on a multi-threaded replica)" \
      "Replica status \(SQL thread not stopped, consistent: (yes, FTWRL blocks the replica commits|GTID set only, FTWRL blocks the replica commits but [^()]+)\)"
  fi
else
  echo "skip: LOG_CONNECTION_TEST_REPLICA_PORT not set, no replica checks"
fi

# 3. --verbose 0 silences them.
quiet_log="${workdir}/mydumper-quiet.log"
"${mydumper_bin}" "${conn_args[@]}" --database "${src_db}" --threads 2 --verbose 0 \
  --outputdir "${workdir}/dump-quiet" --logfile "${quiet_log}" 2>/dev/null ||
  fail "mydumper --verbose 0 failed"
expect_no_line "${quiet_log}" "--verbose 0 has no connection line" "Connection: "
expect_no_line "${quiet_log}" "--verbose 0 has no master status line" "Written master status"

if [[ "${failures}" -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "All log connection/binlog checks passed"
