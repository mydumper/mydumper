#!/bin/bash
#
# Issue #2025: mydumper --pmm-path writes PMM (node_exporter textfile
# collector) metrics while it dumps, without a PMM server.
#
#  - A small database is dumped with --pmm-path=<empty dir> and
#    --pmm-resolution=high. Another session holds LOCK TABLES ... WRITE on the
#    table for a few seconds, so the dump lasts long enough to see the metrics
#    file being written (the PMM thread writes it every second). The dump uses
#    --sync-thread-lock-mode NO_LOCK, so that it waits at the table, once the
#    metrics are written, and not for a global lock (FTWRL, BACKUP STAGE)
#    before them.
#  - While the dump runs, <dir>/mydumper.prom must appear, every line of it
#    must be in the Prometheus text exposition format
#    (metric{label="value",...} number, or a # comment), it must have the
#    queue, object and per table metrics, and it must be rewritten (its inode
#    or modification time changes) at least twice.
#  - The dump must succeed, and once mydumper has ended the metrics file must
#    be gone, as myloader does: a stale file would make PMM go on reporting a
#    finished dump.
#
# Usage: test/test_pmm_metrics.sh <mydumper>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless PMM_TEST_REQUIRE_DB=1. PMM_TEST_LOCK_SECONDS sets how long the dump
# is held (default 6). PMM_TEST_KEEP_WORKDIR=1 keeps the work directory.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
lock_seconds="${PMM_TEST_LOCK_SECONDS:-6}"

if [[ -n "${mysql_password}" ]]; then
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}"
           --batch --skip-column-names)

db="pmm_test_2025"

[[ -x "${mydumper_bin}" ]] || { echo "not executable: ${mydumper_bin}" >&2; exit 1; }

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping PMM metrics test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${PMM_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-pmm.XXXXXX")"
lock_pid=""
dump_pid=""
cleanup() {
  [[ -n "${dump_pid}" ]] && kill -KILL "${dump_pid}" 2>/dev/null
  [[ -n "${lock_pid}" ]] && kill -KILL "${lock_pid}" 2>/dev/null
  wait 2>/dev/null
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${db}\`" >/dev/null 2>&1
  if [[ "${PMM_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Work directory kept: ${workdir}"
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  if [[ -f "${workdir}/mydumper.log" ]]; then
    echo "--- mydumper log (last 30 lines) ---" >&2
    tail -n 30 "${workdir}/mydumper.log" >&2
  fi
  exit 1
}

# An empty defaults file: /etc/mydumper.cnf must not change what is tested.
: > "${workdir}/empty.cnf"
pmm_dir="${workdir}/pmm"
mkdir -p "${pmm_dir}"
prom="${pmm_dir}/mydumper.prom"

"${mysql_cmd[@]}" -e "
  DROP DATABASE IF EXISTS \`${db}\`;
  CREATE DATABASE \`${db}\`;
  CREATE TABLE \`${db}\`.pmm_t1 (id INT PRIMARY KEY, v VARCHAR(32));
  CREATE TABLE \`${db}\`.pmm_t2 (id INT PRIMARY KEY, v VARCHAR(32));
  INSERT INTO \`${db}\`.pmm_t1 VALUES (1,'a'),(2,'b'),(3,'c');
  INSERT INTO \`${db}\`.pmm_t2 VALUES (1,'x'),(2,'y');" || fail "cannot create ${db}"

# Hold the table so the dump waits for about lock_seconds.
"${mysql_cmd[@]}" -e "LOCK TABLES \`${db}\`.pmm_t1 WRITE; DO SLEEP(${lock_seconds}); UNLOCK TABLES;" \
  >/dev/null 2>&1 &
lock_pid=$!
# Wait until the lock is held before starting the dump.
for _ in $(seq 1 50); do
  n=$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM information_schema.PROCESSLIST
                             WHERE INFO LIKE 'DO SLEEP(${lock_seconds})%'" 2>/dev/null)
  [[ "${n:-0}" -ge 1 ]] && break
  sleep 0.1
done

"${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" \
  --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}" \
  ${mysql_password:+--password "${mysql_password}"} \
  --database "${db}" --outputdir "${workdir}/dump" --threads 2 --verbose 3 \
  --sync-thread-lock-mode NO_LOCK \
  --pmm-path="${pmm_dir}" --pmm-resolution=high \
  > "${workdir}/mydumper.log" 2>&1 &
dump_pid=$!

# Sample the metrics file while the dump runs.
seen=0
versions=()
sample=0
while kill -0 "${dump_pid}" 2>/dev/null; do
  if [[ -f "${prom}" ]]; then
    seen=1
    version="$(stat -c '%i %y' "${prom}" 2>/dev/null)"
    if [[ -n "${version}" && ( ${#versions[@]} -eq 0 || "${versions[-1]}" != "${version}" ) ]]; then
      versions+=("${version}")
      cp "${prom}" "${workdir}/sample.${sample}.prom" 2>/dev/null && sample=$((sample + 1))
    fi
  fi
  sleep 0.2
done
wait "${dump_pid}"
dump_status=$?
dump_pid=""
wait "${lock_pid}" 2>/dev/null
lock_pid=""

[[ "${dump_status}" == "0" ]] || fail "mydumper exited with ${dump_status}"
grep -q "Using PMM resolution high at ${pmm_dir}" "${workdir}/mydumper.log" \
  || fail "mydumper did not log the PMM path"
grep -q "^# Finished dump at:" "${workdir}/dump/metadata" 2>/dev/null \
  || fail "the dump is not complete"

[[ "${seen}" == "1" ]] || fail "${prom} never appeared during a dump of ~${lock_seconds}s"
[[ "${sample}" -ge 1 ]] || fail "${prom} appeared but could not be read"
[[ "${#versions[@]}" -ge 2 ]] \
  || fail "${prom} was written ${#versions[@]} time(s) in ~${lock_seconds}s; expected it to be updated"

# Prometheus text exposition format: '# HELP'/'# TYPE'/other comments, or
#   metric_name{label="value",...} value
metric_re='^[a-zA-Z_:][a-zA-Z0-9_:]*(\{([a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*"(,[a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*")*,?)?\})? [-+]?([0-9]+(\.[0-9]*)?([eE][-+]?[0-9]+)?|NaN|[-+]?Inf)( [-+]?[0-9]+)?$'
for f in "${workdir}"/sample.*.prom; do
  [[ -s "${f}" ]] || fail "$(basename "${f}"): empty metrics file"
  [[ "$(tail -c 1 "${f}" | od -An -c | tr -d ' ')" == '\n' ]] \
    || fail "$(basename "${f}"): the last line does not end with a newline"
  while IFS= read -r line; do
    [[ -z "${line}" || "${line}" == \#* ]] && continue
    [[ "${line}" =~ ${metric_re} ]] || fail "$(basename "${f}"): not in the text exposition format: '${line}'"
    [[ "${line}" == mydumper_* ]] || fail "$(basename "${f}"): metric without the mydumper_ prefix: '${line}'"
    # A queue length is small and may be negative (threads waiting): a huge
    # value is a negative one printed as unsigned.
    [[ "${line##* }" =~ ^-?[0-9]{1,12}$ ]] || fail "$(basename "${f}"): implausible value: '${line}'"
  done < "${f}"
done

# The metric names: the last sample has every table, as all tables are known
# once the schema is read.
last="${workdir}/sample.$((sample - 1)).prom"
for expected in \
    'mydumper_queue{name="schema_queue"}' \
    'mydumper_queue{name="transactional_queue"}' \
    'mydumper_queue{name="non_transactional_queue"}' \
    'mydumper_object{name="all_tables"}' \
    'mydumper_object{name="transactional_tables"}' \
    'mydumper_object{name="non_transactional_tables"}'; do
  grep -qF "${expected} " "${last}" || fail "metric ${expected} missing from:
$(cat "${last}")"
done
found_table=0
for f in "${workdir}"/sample.*.prom; do
  grep -q "^mydumper_table{database=\"${db}\",name=\"pmm_t[12]\"} [0-9]" "${f}" && found_table=1
done
[[ "${found_table}" == "1" ]] || fail "no mydumper_table metric for the dumped tables in any sample"

# A finished mydumper leaves no metrics behind.
[[ ! -e "${prom}" ]] || fail "${prom} is still there after mydumper ended"

echo "PMM metrics test passed: ${#versions[@]} versions of ${prom} seen during the dump"
exit 0
