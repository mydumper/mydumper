#!/bin/bash
#
# --header-set of mydumper (issue #2479): the SET statements written in the
# header of the .sql files.
#   - Not given, the headers are the ones of before the option:
#     FOREIGN_KEY_CHECKS=0, SQL_MODE and TIME_ZONE with their version
#     comments, without SQL_MODE with --compact and without TIME_ZONE with
#     --skip-tz-utc.
#   - VARIABLE=VALUE is written as given (a comma inside quotes is kept), in
#     the order of the list. A bare SQL_MODE is the SQL_MODE mydumper
#     prepares for the backup (detected and adjusted), a bare TIME_ZONE is
#     '+00:00', or the session time zone with --skip-tz-utc, and any other
#     bare VARIABLE its value in the session of mydumper. The variables written before keep their version
#     comments, the others are a plain SET.
#   - An empty list writes no SET but SET NAMES (--set-names).
#   - A variable the server can not report is left out with a warning, and
#     the dump does not fail.
#   - It is read from [mydumper], and the command line wins over it.
#   - myloader restores the dumps.
# When a ClickHouse server is reachable, its dump with the [mydumper_clickhouse]
# section of mydumper.cnf has the header of before: FOREIGN_KEY_CHECKS=0 and
# the SQL_MODE of [mydumper_session_variables_clickhouse], without SET NAMES.
#
# Every run uses its own defaults file, so the result does not depend on
# /etc/mydumper.cnf.
#
# Usage: test/test_header_set.sh <mydumper> <myloader> <mydumper.cnf>
# MySQL: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped when unreachable, unless
# HEADER_SET_TEST_REQUIRE_DB=1.
# ClickHouse: $CLICKHOUSE_HOST, $CLICKHOUSE_MYSQL_PORT, $CLICKHOUSE_USER,
# $CLICKHOUSE_PASSWORD (127.0.0.1:9004, default, no password). Its part is
# skipped when unreachable. HEADER_SET_TEST_KEEP_WORKDIR=1 keeps the files.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
cnf_file="${3:-./mydumper.cnf}"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done
[[ -f "${cnf_file}" ]] || { echo "not found: ${cnf_file}" >&2; exit 1; }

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
  echo "Skipping --header-set test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${HEADER_SET_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

src_db="mydumper_issue_2479_header_src"
dst_db="mydumper_issue_2479_header_dst"
ch_db="mydumper_issue_2479_header_ch"
ch_used=0
workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-issue-2479-header.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`" >/dev/null 2>&1
  [[ "${ch_used}" == "1" ]] && "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}" >/dev/null 2>&1
  if [[ "${HEADER_SET_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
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

"${mysql_cmd[@]}" -e "
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
CREATE TABLE \`${src_db}\`.t (id INT PRIMARY KEY, ts TIMESTAMP NULL, v VARCHAR(20));
INSERT INTO \`${src_db}\`.t VALUES (1, '2020-01-01 10:00:00', 'a'), (2, NULL, 'b''c');" ||
  { echo "cannot create ${src_db}" >&2; exit 1; }

empty_cnf="${workdir}/empty.cnf"
: >"${empty_cnf}"

# The SQL_MODE that mydumper writes by default: the one of the server, with
# NO_AUTO_VALUE_ON_ZERO, without the modes detect_sql_mode() removes. Only
# its form is checked here.
sql_mode_line_re="^/\*!40101 SET SQL_MODE='[A-Z_,]*NO_AUTO_VALUE_ON_ZERO[A-Z_,]*'\*/;$"

# dump <name> <defaults file> <options...>: the dump goes to <name>/, the output to <name>.log
dump() {
  local name="$1" cnf="$2"
  shift 2
  rm -rf "${workdir:?}/${name}"
  "${mydumper_bin}" --defaults-file="${cnf}" "${conn_args[@]}" -B "${src_db}" -t 2 -o "${workdir}/${name}" "$@" \
    >"${workdir}/${name}.log" 2>&1
  local rc=$?
  [[ ${rc} -eq 0 ]] || { fail "${name}: exit code ${rc}"; tail -5 "${workdir}/${name}.log" >&2; }
  return ${rc}
}

# header <name>: the lines before the INSERT of the data file of t
header() {
  cat "${workdir}/$1"/*.t.00000.sql 2>/dev/null | sed '/^INSERT/,$d'
}

# expect_header <name> <line regex>...: the header has exactly those lines
expect_header() {
  local name="$1"
  shift
  local -a lines
  mapfile -t lines < <(header "${name}")
  local ok=1
  [[ ${#lines[@]} -eq $# ]] || ok=0
  local i=0
  for re in "$@"; do
    [[ "${lines[$i]:-}" =~ ${re} ]] || ok=0
    i=$((i + 1))
  done
  if [[ ${ok} -eq 1 ]]; then
    pass "${name}: header"
  else
    fail "${name}: header is"
    header "${name}" | sed 's/^/    /' >&2
  fi
}

names_line_re='^/\*!40101 SET NAMES binary\*/;$'
fk_line_re='^/\*!40014 SET FOREIGN_KEY_CHECKS=0\*/;$'
tz_line_re="^/\*!40103 SET TIME_ZONE='\+00:00' \*/;$"

########## Defaults: the headers of before --header-set

dump default "${empty_cnf}" && expect_header default "${names_line_re}" "${fk_line_re}" "${sql_mode_line_re}" "${tz_line_re}"
dump compact "${empty_cnf}" --compact && expect_header compact "${names_line_re}" "${fk_line_re}" "${tz_line_re}"
dump skip_tz "${empty_cnf}" --skip-tz-utc && expect_header skip_tz "${names_line_re}" "${fk_line_re}" "${sql_mode_line_re}"
dump compact_skip_tz "${empty_cnf}" --compact --skip-tz-utc && expect_header compact_skip_tz "${names_line_re}" "${fk_line_re}"
# The default list is the same as writing it
dump default_explicit "${empty_cnf}" --header-set=FOREIGN_KEY_CHECKS=0,SQL_MODE,TIME_ZONE
if [[ "$(header default)" == "$(header default_explicit)" ]]; then
  pass "the default is FOREIGN_KEY_CHECKS=0,SQL_MODE,TIME_ZONE"
else
  fail "the default differs from --header-set=FOREIGN_KEY_CHECKS=0,SQL_MODE,TIME_ZONE"
fi

########## Explicit lists

# In order; VAR=VALUE as given; a bare TIME_ZONE is '+00:00', the other bare names are read from the session; mixed case
dump explicit "${empty_cnf}" \
  "--header-set=time_zone, unique_checks=0,SQL_MODE='NO_AUTO_VALUE_ON_ZERO,NO_ENGINE_SUBSTITUTION',wait_timeout,character_set_client,Foreign_Key_Checks" &&
  expect_header explicit "${names_line_re}" \
    "^/\*!40103 SET TIME_ZONE='\+00:00' \*/;$" \
    '^SET unique_checks=0;$' \
    "^/\*!40101 SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO,NO_ENGINE_SUBSTITUTION'\*/;$" \
    '^SET wait_timeout=2147483;$' \
    "^SET character_set_client='binary';$" \
    "${fk_line_re}"

# A bare TIME_ZONE with --skip-tz-utc is the one of the server
server_tz="$("${mysql_cmd[@]}" -e "SELECT @@SESSION.time_zone")"
dump bare_tz "${empty_cnf}" --skip-tz-utc --header-set=TIME_ZONE &&
  expect_header bare_tz "${names_line_re}" "^/\*!40103 SET TIME_ZONE='${server_tz//+/\\+}' \*/;$"

# An explicit list wins over --compact
dump compact_explicit "${empty_cnf}" --compact --header-set=SQL_MODE &&
  expect_header compact_explicit "${names_line_re}" "${sql_mode_line_re}"

# Empty: only SET NAMES
dump empty "${empty_cnf}" --header-set= && expect_header empty "${names_line_re}"

# A variable the server can not report: left out with a warning
dump unknown "${empty_cnf}" --header-set=no_such_variable,init_connect,FOREIGN_KEY_CHECKS=0 &&
  expect_header unknown "${names_line_re}" "${fk_line_re}"
grep -q "can not read no_such_variable" "${workdir}/unknown.log" &&
  pass "unknown: warning for no_such_variable" || fail "unknown: no warning for no_such_variable"

# Not a variable name, or no value
for bad in "bad name" "X=" "a;b"; do
  if "${mydumper_bin}" --defaults-file="${empty_cnf}" "${conn_args[@]}" -B "${src_db}" -o "${workdir}/bad" \
    --header-set="${bad}" >"${workdir}/bad.log" 2>&1; then
    fail "--header-set='${bad}' is accepted"
  else
    grep -q "is not VARIABLE nor VARIABLE=VALUE" "${workdir}/bad.log" &&
      pass "--header-set='${bad}' is rejected" || fail "--header-set='${bad}': unexpected error"
  fi
done

########## Config file

printf '[mydumper]\nheader-set = FOREIGN_KEY_CHECKS=1,unique_checks=0\n' >"${workdir}/header.cnf"
dump cnf "${workdir}/header.cnf" &&
  expect_header cnf "${names_line_re}" '^/\*!40014 SET FOREIGN_KEY_CHECKS=1\*/;$' '^SET unique_checks=0;$'
dump cnf_cli "${workdir}/header.cnf" --header-set=TIME_ZONE && expect_header cnf_cli "${names_line_re}" "${tz_line_re}"
printf '[mydumper]\nheader-set =\n' >"${workdir}/header_empty.cnf"
dump cnf_empty "${workdir}/header_empty.cnf" && expect_header cnf_empty "${names_line_re}"

########## myloader restores them

for name in explicit empty cnf; do
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  if "${myloader_bin}" --defaults-file="${empty_cnf}" "${conn_args[@]}" -d "${workdir}/${name}" -B "${dst_db}" -t 2 \
    >"${workdir}/load_${name}.log" 2>&1; then
    src="$("${mysql_cmd[@]}" -e "SELECT id, ts, v FROM \`${src_db}\`.t ORDER BY id")"
    dst="$("${mysql_cmd[@]}" -e "SELECT id, ts, v FROM \`${dst_db}\`.t ORDER BY id")"
    [[ "${src}" == "${dst}" ]] && pass "myloader restores ${name}" || fail "myloader restores ${name} with other rows: ${dst}"
  else
    fail "myloader fails on ${name}"
    tail -3 "${workdir}/load_${name}.log" >&2
  fi
done

########## ClickHouse

if "${ch_cmd[@]}" -e "SELECT hostName()" >/dev/null 2>&1; then
  ch_used=1
  "${ch_cmd[@]}" -e "DROP DATABASE IF EXISTS ${ch_db}; CREATE DATABASE ${ch_db};
    CREATE TABLE ${ch_db}.t (id UInt32, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${ch_db}.t VALUES (1, 'a')" || fail "cannot create ${ch_db} in ClickHouse"
  rm -rf "${workdir}/ch"
  if "${mydumper_bin}" --defaults-file="${cnf_file}" "${ch_conn[@]}" -B "${ch_db}" -t 2 -o "${workdir}/ch" >"${workdir}/ch.log" 2>&1; then
    expect_header ch "^SET FOREIGN_KEY_CHECKS=0;$" "^SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO';$"
  else
    fail "the dump from ClickHouse fails"
    tail -3 "${workdir}/ch.log" >&2
  fi
else
  echo "Skipping the ClickHouse part: cannot connect to ${ch_host}:${ch_port}" >&2
fi

if [[ ${failures} -gt 0 ]]; then
  echo "${failures} check(s) failed, see ${workdir}" >&2
  HEADER_SET_TEST_KEEP_WORKDIR=1
  exit 1
fi
echo "All --header-set checks passed"
