#!/bin/bash
#
# An ALTER TABLE sent during a --sync-thread-lock-mode LOCK_ALL --trx-tables
# dump must not freeze the dump, the ALTER and every query on the table
# (issue #2420).
#
# The worker transactions keep the metadata locks they take until the thread
# ends: SHARED_HIGH_PRIO from SHOW INDEX, run while the jobs are created, and
# SHARED_READ from every chunk they read. When the ALTER arrives after some
# workers took a lock on t and before others did:
#   1. the ALTER holds SHARED_UPGRADABLE on t and waits for EXCLUSIVE, that is
#      for the workers that already hold t, idle in mydumper waiting for jobs
#   2. the workers that open t afterwards, to plan its chunks (EXPLAIN) or to
#      dump them, queue behind the ALTER
#   3. the idle workers end their transactions only at shutdown, which waits
#      for the workers in point 2
# Point 3 is a wait inside mydumper, so the server sees no deadlock, and with
# the default lock_wait_timeout (one year) nothing breaks it. Every query on t,
# like the application's, queues behind the ALTER meanwhile.
#
# Two scenarios, each with its own tables, send the ALTER at different times:
#   metadata  as soon as a mydumper connection holds a lock on t, which is the
#             lock of SHOW INDEX, before any data is read. Small tables.
#   data      once a mydumper connection reads a chunk of t, so that workers
#             hold t because they read it. t has 1M rows, in chunks, and three
#             400k-row tables keep other workers busy, as in the issue.
# Each attempt starts the dump, waits for that moment, sends an ALTER that
# adds a column (INSTANT on MySQL 8.0+) and an application SELECT on t, and
# waits for the dump. The dump may finish,
# with every row of every table, or fail cleanly; it must not hang, and the
# ALTER and the SELECT must end. A hang is reported with the processlist and
# the metadata locks on t. The race is not certain, so there are several
# attempts; when no attempt reaches the time to send the ALTER, which fixed
# code may make too short to see, the scenario is reported as not exercised.
#
# Usage: test/test_alter_during_lock_all_dump.sh <mydumper> [scenario...]
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless ALTER_LOCK_ALL_TEST_REQUIRE_DB=1. ALTER_LOCK_ALL_TEST_ATTEMPTS sets
# the attempts per scenario (3). ALTER_LOCK_ALL_TEST_EXTRA_ARGS is added to the
# mydumper command line. ALTER_LOCK_ALL_TEST_KEEP_WORKDIR=1 keeps the dumps
# and logs.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
shift
scenarios=("$@")
[[ ${#scenarios[@]} -eq 0 ]] && scenarios=(metadata data)

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

if [[ -n "${mysql_password}" ]]; then
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

db="alter_lock_all_dump"
# mydumper connects as its own user, so its connections can be told apart
dump_user="alter_lock_all_dumper"
dump_password="alter_lock_all_dumper"
threads=8
attempts="${ALTER_LOCK_ALL_TEST_ATTEMPTS:-3}"
read -r -a extra_args <<<"${ALTER_LOCK_ALL_TEST_EXTRA_ARGS:-}"

[[ -x "${mydumper_bin}" ]] || { echo "not executable: ${mydumper_bin}" >&2; exit 1; }
for scenario in "${scenarios[@]}"; do
  [[ "${scenario}" == metadata || "${scenario}" == data ]] || { echo "unknown scenario: ${scenario}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping ALTER during LOCK_ALL dump test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${ALTER_LOCK_ALL_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi
if [[ "$("${mysql_cmd[@]}" -e "SELECT @@performance_schema" 2>/dev/null)" != "1" ]]; then
  echo "Skipping ALTER during LOCK_ALL dump test: performance_schema is disabled" >&2
  exit 0
fi
# MySQL 5.7 does not instrument the metadata locks by default
mdl_instrument="$("${mysql_cmd[@]}" -e "SELECT ENABLED FROM performance_schema.setup_instruments
  WHERE NAME = 'wait/lock/metadata/sql/mdl'" 2>/dev/null)"
if [[ "${mdl_instrument}" == "NO" ]]; then
  "${mysql_cmd[@]}" -e "UPDATE performance_schema.setup_instruments SET ENABLED = 'YES'
    WHERE NAME = 'wait/lock/metadata/sql/mdl'" ||
    { echo "Skipping ALTER during LOCK_ALL dump test: cannot instrument the metadata locks" >&2; exit 0; }
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-alter-lock-all.XXXXXX")"
dumper_pid=""
alter_pid=""
select_pid=""

# Kills the server sessions of the dump user and of the test's ALTER and SELECT
kill_sessions() {
  local id
  for id in $("${mysql_cmd[@]}" -e "SELECT id FROM information_schema.processlist
      WHERE user = '${dump_user}' OR (db = '${db}' AND id <> CONNECTION_ID())" 2>/dev/null); do
    "${mysql_cmd[@]}" -e "KILL ${id}" >/dev/null 2>&1
  done
}

stop_attempt() {
  [[ -n "${dumper_pid}" ]] && kill -KILL "${dumper_pid}" 2>/dev/null
  kill_sessions
  local p
  for p in "${dumper_pid}" "${alter_pid}" "${select_pid}"; do
    [[ -n "${p}" ]] && wait "${p}" 2>/dev/null
  done
  dumper_pid=""
  alter_pid=""
  select_pid=""
}

cleanup() {
  stop_attempt
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${db}\`; DROP USER IF EXISTS '${dump_user}'@'%';" >/dev/null 2>&1
  [[ "${mdl_instrument}" == "NO" ]] && "${mysql_cmd[@]}" -e "UPDATE performance_schema.setup_instruments
    SET ENABLED = 'NO' WHERE NAME = 'wait/lock/metadata/sql/mdl'" >/dev/null 2>&1
  if [[ "${ALTER_LOCK_ALL_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the dump user" >&2; exit 1; }
DROP USER IF EXISTS '${dump_user}'@'%';
CREATE USER '${dump_user}'@'%' IDENTIFIED BY '${dump_password}';
GRANT ALL ON *.* TO '${dump_user}'@'%';
SQL

# The rows of each table, which the dumps must have
declare -A expected_rows

# create_tables <rows of t> <rows of each other table> <other tables>
create_tables() {
  local i others=""
  expected_rows=([t]="$1")
  for i in $(seq 1 "$3"); do
    others+="CREATE TABLE a${i} LIKE t; INSERT INTO a${i} SELECT * FROM t WHERE id <= $2;"
    expected_rows[a${i}]="$2"
  done
  "${mysql_cmd[@]}" <<SQL >/dev/null
DROP DATABASE IF EXISTS \`${db}\`;
CREATE DATABASE \`${db}\`;
USE \`${db}\`;
CREATE TABLE t (id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, pad VARCHAR(400) NOT NULL) ENGINE=InnoDB;
-- Without recursive CTEs, which MySQL 5.7 lacks, nor MD5(), which MySQL 9 can lack
CREATE TABLE digits (d INT NOT NULL PRIMARY KEY);
INSERT INTO digits VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9);
INSERT INTO t (id, pad) SELECT n, REPEAT(LPAD(HEX(CRC32(n)), 8, '0'), 48) FROM
  (SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 10000 * f.d + 100000 * g.d AS n
   FROM digits a, digits b, digits c, digits e, digits f, digits g) numbers
  WHERE n <= $1;
DROP TABLE digits;
${others}
ANALYZE TABLE t;
SQL
}

dump_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${dump_user}" --password "${dump_password}"
           -B "${db}" --trx-tables --sync-thread-lock-mode LOCK_ALL --order-by-primary
           --threads "${threads}" -v 3 "${extra_args[@]}")

# The connections of the dump user that hold a lock on t, and those waiting for one
locks_on_t() {
  "${mysql_cmd[@]}" -e "SELECT COUNT(DISTINCT th.processlist_id)
    FROM performance_schema.metadata_locks ml
    JOIN performance_schema.threads th ON th.thread_id = ml.owner_thread_id
    WHERE ml.object_type = 'TABLE' AND ml.object_schema = '${db}' AND ml.object_name = 't'
      AND th.processlist_user = '${dump_user}' AND ml.lock_status = '$1'" 2>/dev/null
}

# The connections of the dump user reading a chunk of t
reading_t() {
  "${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM information_schema.processlist
    WHERE user = '${dump_user}' AND command = 'Query'
      AND info LIKE 'SELECT %FROM \`${db}\`.\`t\`%'" 2>/dev/null
}

# Whether it is time to send the ALTER, for scenario $1
alter_time() {
  case "$1" in
    metadata) [[ "$(locks_on_t GRANTED)" -gt 0 ]] ;;
    data) [[ "$(reading_t)" -gt 0 ]] ;;
  esac
}

# check_rows <dump directory>: whether the dump has every row of every table,
# according to the rows that mydumper wrote in its metadata file
check_rows() {
  local table rows ok=0
  for table in "${!expected_rows[@]}"; do
    rows="$(awk -v section="[\`${db}\`.\`${table}\`]" '
      $0 == section { in_section = 1; next }
      /^\[/ { in_section = 0 }
      in_section && $1 == "rows" { print $3 }' "$1/metadata" 2>/dev/null)"
    if [[ "${rows}" != "${expected_rows[${table}]}" ]]; then
      echo "the dump in $1 has ${rows:-no} rows of ${table}, expected ${expected_rows[${table}]}" >&2
      ok=1
    fi
  done
  return "${ok}"
}

show_state() {
  "${mysql_cmd[@]}" --column-names --table -e "SELECT id, user, command, time, state, LEFT(info, 60) AS info
    FROM information_schema.processlist WHERE user = '${dump_user}' OR db = '${db}' ORDER BY id" 2>/dev/null
  "${mysql_cmd[@]}" --column-names --table -e "SELECT th.processlist_id AS conn, th.processlist_user AS user, ml.lock_type, ml.lock_status
    FROM performance_schema.metadata_locks ml
    JOIN performance_schema.threads th ON th.thread_id = ml.owner_thread_id
    WHERE ml.object_type = 'TABLE' AND ml.object_schema = '${db}' AND ml.object_name = 't'
    ORDER BY conn, ml.lock_type" 2>/dev/null
}

failures=0
# run_scenario <scenario>
run_scenario() {
  local scenario="$1" start baseline dump_timeout attempt out sent holders waited rc alter_rc select_rc
  local hangs=0 clean_failures=0 missed=0

  # Baseline: the same dump with nothing else running
  start=$(date +%s)
  if ! "${mydumper_bin}" "${dump_args[@]}" -o "${workdir}/${scenario}.baseline" >"${workdir}/${scenario}.baseline.log" 2>&1; then
    echo "FAIL: ${scenario}: the baseline dump failed:" >&2
    tail -5 "${workdir}/${scenario}.baseline.log" >&2
    failures=$((failures + 1))
    return
  fi
  baseline=$(( $(date +%s) - start ))
  if ! check_rows "${workdir}/${scenario}.baseline"; then
    echo "FAIL: ${scenario}: the baseline dump is incomplete" >&2
    failures=$((failures + 1))
    return
  fi
  # Seconds the dump may take, after the ALTER, before it is considered hung
  dump_timeout=$(( baseline * 5 > 30 ? baseline * 5 : 30 ))
  echo "${scenario}: baseline dump ${baseline}s; an attempt is considered hung after ${dump_timeout}s"

  for attempt in $(seq 1 "${attempts}"); do
    out="${workdir}/${scenario}.attempt${attempt}"
    "${mydumper_bin}" "${dump_args[@]}" -o "${out}" >"${out}.log" 2>&1 &
    dumper_pid=$!

    sent=0
    while kill -0 "${dumper_pid}" 2>/dev/null; do
      if alter_time "${scenario}"; then
        sent=1
        break
      fi
      sleep 0.02
    done
    if [[ "${sent}" -eq 0 ]]; then
      wait "${dumper_pid}"
      rc=$?
      dumper_pid=""
      missed=$((missed + 1))
      echo "${scenario}: attempt ${attempt}: the dump ended (exit code ${rc}) before the time to send the ALTER"
      continue
    fi
    holders="$(locks_on_t GRANTED)"

    "${mysql_cmd[@]}" -D "${db}" -e "ALTER TABLE t ADD COLUMN c_test INT NULL" \
      >"${out}.alter.log" 2>&1 &
    alter_pid=$!
    sleep 1
    "${mysql_cmd[@]}" -D "${db}" -e "SELECT id FROM t WHERE id = 1" >"${out}.select.log" 2>&1 &
    select_pid=$!

    waited=0
    while kill -0 "${dumper_pid}" 2>/dev/null && (( waited < dump_timeout )); do
      sleep 1
      waited=$((waited + 1))
    done

    if kill -0 "${dumper_pid}" 2>/dev/null; then
      hangs=$((hangs + 1))
      echo "FAIL: ${scenario}: attempt ${attempt}: mydumper still running ${dump_timeout}s after the ALTER" \
           "(${holders} mydumper connection(s) held t when it was sent; $(locks_on_t PENDING) wait for t now)" >&2
      show_state >&2
      stop_attempt
    else
      wait "${dumper_pid}"
      rc=$?
      dumper_pid=""
      wait "${alter_pid}"; alter_rc=$?
      wait "${select_pid}"; select_rc=$?
      alter_pid=""
      select_pid=""
      if [[ "${rc}" -ne 0 ]]; then
        clean_failures=$((clean_failures + 1))
        echo "${scenario}: attempt ${attempt}: mydumper failed cleanly (exit code ${rc}):"
        grep -m 1 CRITICAL "${out}.log" || tail -3 "${out}.log"
      elif check_rows "${out}"; then
        echo "${scenario}: attempt ${attempt}: mydumper finished (${holders} mydumper connection(s) held t when the ALTER was sent)"
      else
        echo "FAIL: ${scenario}: attempt ${attempt}: mydumper succeeded, but its dump is incomplete" >&2
        hangs=$((hangs + 1))
      fi
      if [[ "${alter_rc}" -ne 0 || "${select_rc}" -ne 0 ]]; then
        echo "FAIL: ${scenario}: attempt ${attempt}: the ALTER (exit code ${alter_rc}) or the SELECT (exit code ${select_rc}) failed:" >&2
        cat "${out}.alter.log" "${out}.select.log" >&2
        hangs=$((hangs + 1))
      fi
    fi
    # Leave t as it was for the next attempt
    "${mysql_cmd[@]}" -D "${db}" -e "ALTER TABLE t DROP COLUMN c_test" >/dev/null 2>&1
  done

  if [[ "${missed}" -eq "${attempts}" ]]; then
    echo "WARNING: ${scenario}: not exercised, no attempt reached the time to send the ALTER" >&2
  fi
  failures=$((failures + hangs))
  echo "${scenario}: ${hangs} of ${attempts} attempt(s) failed, ${clean_failures} dump(s) failed cleanly, ${missed} missed the race"
}

for scenario in "${scenarios[@]}"; do
  case "${scenario}" in
    # The window is before the data is read, so the size of t does not matter
    metadata) create_tables 10000 10000 2 ;;
    data) create_tables 1000000 400000 3 ;;
  esac || { echo "cannot create the tables of scenario ${scenario}" >&2; exit 1; }
  run_scenario "${scenario}"
done

if [[ "${failures}" -ne 0 ]]; then
  echo "ALTER during LOCK_ALL dump test: ${failures} failure(s)" >&2
  exit 1
fi
echo "ALTER during LOCK_ALL dump test passed"
