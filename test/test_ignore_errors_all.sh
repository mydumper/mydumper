#!/bin/bash
#
# --ignore-errors=ALL (#2327): myloader goes on after any SQL error.
#
# A table is dumped and one of its rows is broken in the data file: its string
# value loses its quotes, so the server rejects the INSERT with ERROR 1054.
#   - without --ignore-errors, myloader fails;
#   - with --ignore-errors=ALL --rows 1, only the broken row is lost: the other
#     rows are restored, myloader exits 0, logs the error with the file name and
#     its line, reports how many errors were ignored and never logs the values
#     of the rows, neither in the text log nor with --machine-log-json (only
#     the server's error message, which names the broken value);
#   - --ignore-errors without a value and 0 are synonyms of ALL, and ALL is
#     case insensitive;
#   - an explicit error number keeps working, also as a separate argument;
#   - a value that is neither a number nor ALL is rejected.
#
# Usage: test/test_ignore_errors_all.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless IGNORE_ERRORS_TEST_REQUIRE_DB=1. IGNORE_ERRORS_TEST_KEEP_WORKDIR=1
# keeps the dump and logs.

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

src_db="ignore_errors_all_src"
dst_db="ignore_errors_all_dst"
rows=300
broken=150

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping --ignore-errors=ALL test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${IGNORE_ERRORS_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/ignore-errors-all.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${IGNORE_ERRORS_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# Every value holds "secret", which must never reach a log
values=""
for ((i = 1; i <= rows; i++)); do
  values+="${values:+,}(${i},'secret${i}')"
done
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
CREATE TABLE \`${src_db}\`.t (id INT NOT NULL PRIMARY KEY, v VARCHAR(20)) ENGINE=InnoDB;
INSERT INTO \`${src_db}\`.t VALUES ${values};
SQL

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }
ok() { echo "ok   [$1] $2"; }

dump="${workdir}/dump"
# mydumper accepts the option too, as it is common to both
if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${dump}" --ignore-errors=ALL \
    --sync-thread-lock-mode NO_LOCK -t 2 -v 3 >"${workdir}/mydumper.log" 2>&1; then
  fail dump "mydumper --ignore-errors=ALL failed:"
  tail -3 "${workdir}/mydumper.log" | sed 's/^/       /'
  exit 1
fi
data_file=$(cd "${dump}" && ls "${src_db}".t.*.sql | grep -v schema | head -1)
[[ -n "${data_file}" ]] || { fail dump "no data file in ${dump}"; exit 1; }
# Remove the quotes, ' or ", of one value: ERROR 1054 Unknown column 'secret150'
sed -i -E "s/[\"']secret${broken}[\"']/secret${broken}/" "${dump}/${data_file}"
broken_line=$(grep -n "secret${broken}" "${dump}/${data_file}" | cut -d: -f1)
grep -qE "[\"']secret${broken}[\"']" "${dump}/${data_file}" && { fail dump "the row could not be broken"; exit 1; }

# load <log> [myloader options...]
load() {
  local log=$1; shift
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  "${myloader_bin}" "${conn_args[@]}" -d "${dump}" -B "${src_db}:${dst_db}" -t 2 -v 3 "$@" >"${log}" 2>&1
}
count() { "${mysql_cmd[@]}" "${dst_db}" -e "SELECT COUNT(*) FROM t" 2>/dev/null; }

# The values of the rows must stay out of the logs. Only the server's error
# message is logged, and it names the broken value as an unknown column.
check_no_values() {
  local label=$1 log=$2
  if grep -oE "secret[0-9]+" "${log}" | grep -qv "^secret${broken}$"; then
    fail "${label}" "the log holds row values:"
    grep -E "secret[0-9]+" "${log}" | grep -vE "Unknown column 'secret${broken}'" | head -3 | sed 's/^/       /'
  fi
  if grep "secret${broken}" "${log}" | grep -qv "Unknown column 'secret${broken}'"; then
    fail "${label}" "the broken row is logged outside of the server's error message:"
    grep "secret${broken}" "${log}" | grep -v "Unknown column 'secret${broken}'" | head -3 | sed 's/^/       /'
  fi
}

# Without --ignore-errors the restore fails
if (load "${workdir}/no_ignore.log") 2>/dev/null; then
  fail no_ignore "myloader did not fail on the broken row"
else
  ok no_ignore "myloader fails on the broken row"
fi

# ALL with one row per INSERT: only the broken row is lost
for value in "" ALL all 0; do
  label="all_${value:-no_value}"
  log="${workdir}/${label}.log"
  failures_before=${failures}
  if ! load "${log}" --ignore-errors${value:+=${value}} --rows 1; then
    fail "${label}" "myloader --ignore-errors${value:+=${value}} failed:"
    grep -E 'CRITICAL|ERROR' "${log}" | head -3 | sed 's/^/       /'
    continue
  fi
  n=$(count)
  [[ "${n}" == "$((rows - 1))" ]] || fail "${label}" "${n} rows restored, expected $((rows - 1))"
  grep -q "ERROR 1054 ignored by --ignore-errors: Unknown column .* in line ${broken_line} of ${data_file}" "${log}" ||
    fail "${label}" "no warning with the error, line ${broken_line} and ${data_file}"
  grep -q "Errors ignored by --ignore-errors: 1$" "${log}" || fail "${label}" "the ignored errors are not reported"
  check_no_values "${label}" "${log}"
  [[ ${failures} -eq ${failures_before} ]] && ok "${label}" "${n} rows restored, the broken row was ignored"
done

# The whole INSERT fails, still without values in the log
label=all_whole_insert
log="${workdir}/${label}.log"
if load "${log}" --ignore-errors=ALL; then
  grep -q "ERROR 1054 ignored by --ignore-errors: Unknown column .* in lines [0-9]* to [0-9]* of ${data_file}" "${log}" ||
    fail "${label}" "no warning with the lines of ${data_file}"
  check_no_values "${label}" "${log}"
  ok "${label}" "the failing INSERT was ignored ($(count) rows restored)"
else
  fail "${label}" "myloader --ignore-errors=ALL failed"
fi

# --machine-log-json does not log the statement of a data error
label=all_json
log="${workdir}/${label}.log"
if load "${log}" --ignore-errors=ALL --rows 1 --machine-log-json; then
  grep -q '"status":"ignored"' "${log}" || fail "${label}" "no ignored event"
  grep -q '"ignored_errors":"1"' "${log}" || fail "${label}" "the summary does not report the ignored error"
  check_no_values "${label}" "${log}"
  [[ "$(count)" == "$((rows - 1))" ]] && ok "${label}" "ignored event without values"
else
  fail "${label}" "myloader --ignore-errors=ALL --machine-log-json failed"
fi

# An explicit error number keeps working
label=explicit
log="${workdir}/${label}.log"
if load "${log}" --ignore-errors=1062,1054 --rows 1 && [[ "$(count)" == "$((rows - 1))" ]]; then
  ok "${label}" "--ignore-errors=1062,1054 ignores the broken row"
else
  fail "${label}" "--ignore-errors=1062,1054 did not ignore the broken row"
fi

label=explicit_separate
log="${workdir}/${label}.log"
if load "${log}" --ignore-errors 1054 --rows 1 && [[ "$(count)" == "$((rows - 1))" ]]; then
  ok "${label}" "--ignore-errors 1054 ignores the broken row"
else
  fail "${label}" "--ignore-errors 1054 did not ignore the broken row"
fi

# Another error number does not ignore it
if (load "${workdir}/other.log" --ignore-errors=1062) 2>/dev/null; then
  fail other "--ignore-errors=1062 ignored ERROR 1054"
else
  ok other "--ignore-errors=1062 does not ignore ERROR 1054"
fi

# A value that is neither a number nor ALL is rejected
if "${myloader_bin}" "${conn_args[@]}" -d "${dump}" --ignore-errors=foo >"${workdir}/bad.log" 2>&1; then
  fail bad_value "--ignore-errors=foo was accepted"
elif grep -q "'foo' is not an error number nor ALL" "${workdir}/bad.log"; then
  ok bad_value "--ignore-errors=foo is rejected"
else
  fail bad_value "--ignore-errors=foo failed without saying why:"
  tail -2 "${workdir}/bad.log" | sed 's/^/       /'
fi

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "--ignore-errors=ALL goes on after the errors without logging the rows"
