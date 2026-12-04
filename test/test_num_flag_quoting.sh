#!/bin/bash
#
# Reproduces issue #2413: mydumper writes VARCHAR values without quotes when
# the client library reports NUM_FLAG on string columns, and still reports
# success.
#
# The reporter hit it with MariaDB's mysqlclient-compat libmariadb.so.3. To
# reproduce it with any client library, mydumper runs with the fake_num_flag
# LD_PRELOAD library (test/fake_num_flag), which sets NUM_FLAG on the string
# columns of the tables named in FAKE_NUM_FLAG_TABLES.
#
# Two tables are dumped and restored, each in its own run:
#   text_values    '', "O'Brien", 'hello world' ...: unquoted, the restore
#                  fails with ERROR 1064.
#   number_like    '00123', '1e3', '0x41', '-0' ...: unquoted, the restore
#                  succeeds but the values change ('00123' -> '123').
# Both also hold NULL and an INT column, which must keep working.
#
# A run passes when mydumper either fails with an error (it refuses to trust
# the metadata) or succeeds and the restored table is identical to the source.
# It fails when mydumper succeeds but the dump cannot be restored or restores
# different values: that is the bug.
#
# Each table is also dumped with FAKE_NUM_FLAG_MODE=type, where the library
# reports the VARCHAR column as an INT. mydumper can only detect it by
# comparing with the declared types, and it must fail.
#
# Before the faked runs, a control run without the library checks that the
# test itself works.
#
# Usage: test/test_num_flag_quoting.sh <mydumper> <myloader> <libfake_num_flag.so>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless NUM_FLAG_TEST_REQUIRE_DB=1. NUM_FLAG_TEST_KEEP_WORKDIR=1 keeps the
# dumps and logs.

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"
shim_lib="${3:-./libfake_num_flag.so}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
mysql_cmd=(mysql --protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}" --batch --skip-column-names)

src_db="mydumper_issue_2413_src"
dst_db="mydumper_issue_2413_dst"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done
[[ -f "${shim_lib}" ]] || { echo "fake_num_flag library not found: ${shim_lib}" >&2; exit 1; }
shim_lib="$(cd "$(dirname "${shim_lib}")" && pwd)/$(basename "${shim_lib}")"

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping NUM_FLAG quoting test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${NUM_FLAG_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-issue-2413.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${NUM_FLAG_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE text_values (
  id INT NOT NULL PRIMARY KEY,
  n  INT NULL,
  v  VARCHAR(64) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
INSERT INTO text_values VALUES
  (1, 10, 'hello world'),
  (2, 20, ''),
  (3, NULL, NULL),
  (4, 40, 'O''Brien'),
  (5, 50, '00123');
CREATE TABLE number_like (
  id INT NOT NULL PRIMARY KEY,
  n  INT NULL,
  v  VARCHAR(64) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
INSERT INTO number_like VALUES
  (1, 10, '00123'),
  (2, 20, '1e3'),
  (3, NULL, NULL),
  (4, 40, '0x41'),
  (5, 50, '-0'),
  (6, 60, '12.50');
SQL

failures=0

# run <label> <table> <use_shim:0|1> [fake mode: flag|type]
run() {
  local label=$1 table=$2 use_shim=$3 mode=${4:-flag}
  local dir="${workdir}/${label}" shim_log="${workdir}/${label}.shim.log"
  mkdir -p "${dir}"
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"

  local env_args=()
  if [[ "${use_shim}" == "1" ]]; then
    env_args=(LD_PRELOAD="${shim_lib}" FAKE_NUM_FLAG_TABLES="${table}" FAKE_NUM_FLAG_LOG="${shim_log}" FAKE_NUM_FLAG_MODE="${mode}")
  fi

  env "${env_args[@]}" "${mydumper_bin}" "${conn_args[@]}" \
    -B "${src_db}" -T "${src_db}.${table}" -o "${dir}/dump" \
    --sync-thread-lock-mode NO_LOCK -t 1 -v 3 \
    > "${dir}/mydumper.log" 2>&1
  local dump_rc=$?

  if [[ "${use_shim}" == "1" && ! -s "${shim_log}" ]]; then
    echo "ERROR [${label}] fake_num_flag did not alter any field: LD_PRELOAD had no effect" >&2
    failures=$((failures + 1)); return
  fi

  local data_file
  data_file=$(ls "${dir}/dump/"*".${table}."[0-9]*.sql 2>/dev/null | head -1)

  if [[ ${dump_rc} -ne 0 ]]; then
    if [[ "${use_shim}" == "1" ]]; then
      echo "ok   [${label}] mydumper rejected the contradictory metadata (exit ${dump_rc}):"
      grep -E 'CRITICAL' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    else
      echo "FAIL [${label}] mydumper failed without the fake library (exit ${dump_rc})"
      sed 's/^/       /' "${dir}/mydumper.log"
      failures=$((failures + 1))
    fi
    return
  fi

  "${myloader_bin}" "${conn_args[@]}" -d "${dir}/dump" -B "${dst_db}" \
    -t 1 -v 3 --checksum skip > "${dir}/myloader.log" 2>&1
  local load_rc=$?

  local diff_rows="?"
  if [[ ${load_rc} -eq 0 ]]; then
    # stderr apart: client warnings (MariaDB's "Deprecated program name",
    # "--ssl-verify-server-cert is disabled") are not part of the count
    diff_rows=$("${mysql_cmd[@]}" -e "
      SELECT (SELECT COUNT(*) FROM \`${src_db}\`.${table} s LEFT JOIN \`${dst_db}\`.${table} d
                ON d.id = s.id AND d.n <=> s.n AND BINARY d.v <=> BINARY s.v WHERE d.id IS NULL)
           + ABS((SELECT COUNT(*) FROM \`${src_db}\`.${table}) - (SELECT COUNT(*) FROM \`${dst_db}\`.${table}));" \
      2> "${dir}/diff_rows.err")
  fi

  if [[ ${load_rc} -eq 0 && "${diff_rows}" == "0" ]]; then
    echo "ok   [${label}] dump succeeded and the restored table matches the source"
    return
  fi

  failures=$((failures + 1))
  echo "FAIL [${label}] mydumper exited 0 but the dump does not restore the source data"
  if [[ ${load_rc} -ne 0 ]]; then
    echo "       myloader exit ${load_rc}:"
    grep -iE 'error|critical' "${dir}/myloader.log" | head -3 | sed 's/^/         /'
  else
    echo "       ${diff_rows} rows differ (source -> restored):"
    [[ -s "${dir}/diff_rows.err" ]] && sed 's/^/         /' "${dir}/diff_rows.err"
    "${mysql_cmd[@]}" -e "
      SELECT CONCAT('         id=', s.id, '  ', QUOTE(s.v), ' -> ', QUOTE(d.v))
        FROM \`${src_db}\`.${table} s JOIN \`${dst_db}\`.${table} d ON d.id = s.id
       WHERE NOT (BINARY d.v <=> BINARY s.v) OR NOT (d.n <=> s.n);"
  fi
  if [[ -n "${data_file}" ]]; then
    echo "       INSERT written by mydumper (${data_file##*/}):"
    grep -v '^/\*' "${data_file}" | grep -v '^$' | sed 's/^/         /'
  fi
  if [[ -s "${shim_log}" ]]; then
    echo "       metadata altered by fake_num_flag:"
    sed 's/^/         /' "${shim_log}"
  fi
}

echo "== control: real client library metadata =="
run control_text_values text_values 0
run control_number_like number_like 0
if [[ ${failures} -ne 0 ]]; then
  echo "control runs failed: the test environment is broken, not issue #2413" >&2
  exit 2
fi

echo "== issue #2413: NUM_FLAG set on VARCHAR columns =="
run num_flag_text_values text_values 1
run num_flag_number_like number_like 1

echo "== issue #2413: VARCHAR columns reported as INT (type and NUM_FLAG) =="
run int_type_text_values text_values 1 type
run int_type_number_like number_like 1 type

if [[ ${failures} -ne 0 ]]; then
  echo "issue #2413 reproduced: ${failures} run(s) reported success with an unrestorable or wrong dump"
  exit 1
fi
echo "issue #2413 not reproduced: string columns are quoted (or the dump is rejected)"
