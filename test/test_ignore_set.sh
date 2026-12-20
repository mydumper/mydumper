#!/bin/bash
#
# --ignore-set of mydumper and myloader (issue #2479): the session variables
# it names are not set on the connections, whether they come from the code
# (FOREIGN_KEY_CHECKS=0, WAIT_TIMEOUT, the detected SQL_MODE...) or from the
# [mydumper_session_variables] and [myloader_session_variables] sections.
# The names are matched case-insensitively, and --ignore-set is read from the
# command line or from [mydumper]/[myloader], the command line winning.
# An ignored SQL_MODE or FOREIGN_KEY_CHECKS is still written in the headers
# of the backup by mydumper, and myloader leaves out the SET of the headers it
# ignores. Without --ignore-set the SET statements are the ones of before.
#
# The statements sent are captured by the capture_queries LD_PRELOAD library
# (test/capture_queries). Every run uses its own defaults file, so the result
# does not depend on /etc/mydumper.cnf.
#
# When a ClickHouse server is reachable, mydumper also dumps from it with the
# [mydumper_clickhouse] section of mydumper.cnf, whose ignore-set leaves out
# the variables of MySQL that ClickHouse rejects: no SET may fail.
#
# Usage: test/test_ignore_set.sh <mydumper> <myloader> <libcapture_queries.so> <mydumper.cnf>
# MySQL: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped when unreachable, unless
# IGNORE_SET_TEST_REQUIRE_DB=1.
# ClickHouse: $CLICKHOUSE_HOST, $CLICKHOUSE_MYSQL_PORT, $CLICKHOUSE_USER,
# $CLICKHOUSE_PASSWORD (127.0.0.1:9004, default, no password). Its part is
# skipped when unreachable. IGNORE_SET_TEST_KEEP_WORKDIR=1 keeps the files.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
shim_lib="${3:-./libcapture_queries.so}"
cnf_file="${4:-./mydumper.cnf}"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done
for f in "${shim_lib}" "${cnf_file}"; do
  [[ -f "${f}" ]] || { echo "not found: ${f}" >&2; exit 1; }
done
shim_lib="$(cd "$(dirname "${shim_lib}")" && pwd)/$(basename "${shim_lib}")"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"
conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
[[ -n "${mysql_password}" ]] && conn_args+=(--password "${mysql_password}")
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}" --batch --skip-column-names)
[[ -n "${mysql_password}" ]] && mysql_cmd+=("--password=${mysql_password}")

ch_host="${CLICKHOUSE_HOST:-127.0.0.1}"
ch_port="${CLICKHOUSE_MYSQL_PORT:-9004}"
ch_user="${CLICKHOUSE_USER:-default}"
ch_password="${CLICKHOUSE_PASSWORD:-}"
ch_conn=(--host "${ch_host}" --port "${ch_port}" --user "${ch_user}")
[[ -n "${ch_password}" ]] && ch_conn+=(--password "${ch_password}")
ch_cmd=(mysql --protocol=tcp --host "${ch_host}" --port "${ch_port}" --user "${ch_user}" --batch --skip-column-names)
[[ -n "${ch_password}" ]] && ch_cmd+=("--password=${ch_password}")

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping --ignore-set test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${IGNORE_SET_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

src_db="mydumper_issue_2479_src"
dst_db="mydumper_issue_2479_dst"
ch_db="mydumper_issue_2479_ch"
ch_used=0
workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-issue-2479.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`" >/dev/null 2>&1
  [[ "${ch_used}" == "1" ]] && "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  if [[ "${IGNORE_SET_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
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
pass() { echo "ok: $*"; }

# A child row without its parent: restored only with FOREIGN_KEY_CHECKS=0
"${mysql_cmd[@]}" -e "
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
CREATE TABLE \`${src_db}\`.parent (id INT PRIMARY KEY);
CREATE TABLE \`${src_db}\`.child (id INT PRIMARY KEY, parent_id INT,
  FOREIGN KEY (parent_id) REFERENCES \`${src_db}\`.parent (id));
SET FOREIGN_KEY_CHECKS=0;
INSERT INTO \`${src_db}\`.parent VALUES (1), (2);
INSERT INTO \`${src_db}\`.child VALUES (1, 1), (2, 3);" || { echo "cannot create ${src_db}" >&2; exit 1; }

empty_cnf="${workdir}/empty.cnf"
: >"${empty_cnf}"

# run <name> <program> <args...>: the statements go to <name>.sql, the output to <name>.log
run() {
  local name="$1"
  shift
  rm -f "${workdir}/${name}.sql"
  CAPTURE_QUERIES_FILE="${workdir}/${name}.sql" LD_PRELOAD="${shim_lib}" "$@" >"${workdir}/${name}.log" 2>&1
  local rc=$?
  touch "${workdir}/${name}.sql"
  if [[ ${rc} -ne 0 ]]; then
    fail "${name}: exit code ${rc}"
    tail -5 "${workdir}/${name}.log" >&2
  fi
  if grep -q "Set session failed" "${workdir}/${name}.log"; then
    fail "${name}: a SET failed"
    grep "Set session failed" "${workdir}/${name}.log" | head -3 >&2
  fi
  return ${rc}
}

# sets <name> <variable>: whether the session variable was SET on a connection
sets() {
  grep -qiE "^(/\*![0-9]+ )?SET SESSION $2 =" "${workdir}/$1.sql"
}
expect_set() {
  if sets "$1" "$2"; then pass "$1 sets $2"; else fail "$1 does not set $2"; fi
}
expect_not_set() {
  if sets "$1" "$2"; then fail "$1 sets $2: $(grep -iE "SET SESSION $2 =" "${workdir}/$1.sql" | head -1)"; else pass "$1 does not set $2"; fi
}

dump() {
  local name="$1" cnf="$2"
  shift 2
  rm -rf "${workdir}/${name}"
  run "${name}" "${mydumper_bin}" --defaults-file="${cnf}" "${conn_args[@]}" -B "${src_db}" -t 2 -o "${workdir}/${name}" "$@"
}

########## mydumper

# Default: every variable of the code is set
dump dump_default "${empty_cnf}"
for v in FOREIGN_KEY_CHECKS SQL_MODE WAIT_TIMEOUT NET_WRITE_TIMEOUT INFORMATION_SCHEMA_STATS_EXPIRY; do
  expect_set dump_default "${v}"
done

# On the command line, in any case and with spaces
dump dump_ignored "${empty_cnf}" --ignore-set="foreign_key_checks, Sql_Mode,wait_timeout,information_schema_stats_expiry"
for v in FOREIGN_KEY_CHECKS SQL_MODE WAIT_TIMEOUT INFORMATION_SCHEMA_STATS_EXPIRY; do
  expect_not_set dump_ignored "${v}"
done
expect_set dump_ignored NET_WRITE_TIMEOUT
# They are still written in the backup
for v in SQL_MODE FOREIGN_KEY_CHECKS; do
  # The file names may be masqueraded: any data file of child
  if cat "${workdir}"/dump_ignored/*.child.00000.sql 2>/dev/null | grep -q "SET ${v}="; then
    pass "dump_ignored writes ${v} in the backup"
  else
    fail "dump_ignored does not write ${v} in the backup"
  fi
done

# In [mydumper], also for a variable of [mydumper_session_variables]
cat >"${workdir}/mydumper_ignore.cnf" <<EOF
[mydumper]
ignore-set = net_write_timeout,Character_Set_Results

[mydumper_session_variables]
FOREIGN_KEY_CHECKS = 1
CHARACTER_SET_RESULTS = NULL
EOF
dump dump_cnf "${workdir}/mydumper_ignore.cnf"
expect_not_set dump_cnf NET_WRITE_TIMEOUT
expect_not_set dump_cnf CHARACTER_SET_RESULTS
if grep -qiE "^SET SESSION FOREIGN_KEY_CHECKS = 1" "${workdir}/dump_cnf.sql"; then
  pass "dump_cnf sets FOREIGN_KEY_CHECKS from [mydumper_session_variables]"
else
  fail "dump_cnf does not set FOREIGN_KEY_CHECKS = 1"
fi

# The command line wins over [mydumper]
dump dump_cnf_cli "${workdir}/mydumper_ignore.cnf" --ignore-set=FOREIGN_KEY_CHECKS
expect_not_set dump_cnf_cli FOREIGN_KEY_CHECKS
expect_set dump_cnf_cli NET_WRITE_TIMEOUT
expect_set dump_cnf_cli CHARACTER_SET_RESULTS

########## myloader

load() {
  local name="$1" cnf="$2"
  shift 2
  run "${name}" "${myloader_bin}" --defaults-file="${cnf}" "${conn_args[@]}" -d "${workdir}/dump_default" \
    -B "${dst_db}" -o -t 2 "$@"
}
child_rows() {
  "${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${dst_db}\`.child" 2>/dev/null
}

# Default: FOREIGN_KEY_CHECKS=0 from the code, so the orphan row is restored
load load_default "${empty_cnf}"
expect_set load_default FOREIGN_KEY_CHECKS
[[ "$(child_rows)" == "2" ]] && pass "load_default restores the orphan row" || fail "load_default: child has '$(child_rows)' rows"

# Ignored: neither the session nor the headers of the files set it, and the
# orphan row fails the foreign key, which aborts myloader
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
rm -f "${workdir}/load_ignored.sql"
(CAPTURE_QUERIES_FILE="${workdir}/load_ignored.sql" LD_PRELOAD="${shim_lib}" "${myloader_bin}" --defaults-file="${empty_cnf}" \
  "${conn_args[@]}" -d "${workdir}/dump_default" -B "${dst_db}" -o -t 2 --ignore-set=foreign_key_checks >"${workdir}/load_ignored.log" 2>&1; :) 2>/dev/null
touch "${workdir}/load_ignored.sql"
if grep -qi "FOREIGN_KEY_CHECKS" "${workdir}/load_ignored.sql"; then
  fail "load_ignored sends FOREIGN_KEY_CHECKS: $(grep -i FOREIGN_KEY_CHECKS "${workdir}/load_ignored.sql" | head -1)"
else
  pass "load_ignored sends no FOREIGN_KEY_CHECKS"
fi
grep -q "foreign key constraint fails" "${workdir}/load_ignored.log" &&
  pass "load_ignored: the orphan row fails the foreign key" ||
  fail "load_ignored: the orphan row did not fail the foreign key"

# In [myloader], over [myloader_session_variables]; the orphan row fails again
cat >"${workdir}/myloader_ignore.cnf" <<EOF
[myloader]
ignore-set = Foreign_Key_Checks

[myloader_session_variables]
FOREIGN_KEY_CHECKS = 0 /*!40114
UNIQUE_CHECKS = 0 /*!40114
EOF
"${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
rm -f "${workdir}/load_cnf.sql"
(CAPTURE_QUERIES_FILE="${workdir}/load_cnf.sql" LD_PRELOAD="${shim_lib}" "${myloader_bin}" --defaults-file="${workdir}/myloader_ignore.cnf" \
  "${conn_args[@]}" -d "${workdir}/dump_default" -B "${dst_db}" -o -t 2 >"${workdir}/load_cnf.log" 2>&1; :) 2>/dev/null
touch "${workdir}/load_cnf.sql"
expect_not_set load_cnf FOREIGN_KEY_CHECKS
expect_set load_cnf UNIQUE_CHECKS

########## ClickHouse

if "${ch_cmd[@]}" -e "SELECT hostName()" >/dev/null 2>&1; then
  ch_used=1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}; CREATE DATABASE ${ch_db};
    CREATE TABLE ${ch_db}.t (id UInt32, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${ch_db}.t VALUES (1, 'a'), (2, 'b')" || fail "cannot create ${ch_db} in ClickHouse"
  rm -rf "${workdir}/dump_ch"
  run dump_ch "${mydumper_bin}" --defaults-file="${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" -t 2 -o "${workdir}/dump_ch"
  for v in SQL_MODE FOREIGN_KEY_CHECKS CHARACTER_SET_RESULTS INFORMATION_SCHEMA_STATS_EXPIRY; do
    expect_not_set dump_ch "${v}"
  done
  if cat "${workdir}"/dump_ch/*.t.00000.sql 2>/dev/null | grep -q "^SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO';"; then
    pass "dump_ch writes the SQL_MODE of [mydumper_session_variables_clickhouse] in the backup"
  else
    fail "dump_ch does not write SQL_MODE='NO_AUTO_VALUE_ON_ZERO' in the backup"
  fi
else
  echo "Skipping the ClickHouse part: cannot connect to ${ch_host}:${ch_port}" >&2
fi

if [[ ${failures} -gt 0 ]]; then
  echo "${failures} check(s) failed, see ${workdir}" >&2
  IGNORE_SET_TEST_KEEP_WORKDIR=1
  exit 1
fi
echo "All --ignore-set checks passed"
