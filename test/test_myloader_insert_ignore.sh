#!/bin/bash
#
# myloader --insert-ignore: restoring a dump again into a table that already
# holds some of its rows.
#
# Each dump is restored, then the restored table loses a third of its rows and
# one row is changed. The dump is restored again with --skip-create-table:
#   - without --insert-ignore, an INSERT dump fails with a duplicate key;
#   - with --insert-ignore, the missing rows come back, the changed row is
#     kept as it is (INSERT IGNORE, not REPLACE) and myloader exits 0.
# A dump made with mydumper --replace keeps its REPLACE: the changed row gets
# its dumped value back.
#
# Usage: test/test_myloader_insert_ignore.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless INSERT_IGNORE_TEST_REQUIRE_DB=1. INSERT_IGNORE_TEST_KEEP_WORKDIR=1
# keeps the dumps and logs.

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

src_db="myloader_insert_ignore_src"
dst_db="myloader_insert_ignore_dst"
rows=300

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping myloader --insert-ignore test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${INSERT_IGNORE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/myloader-insert-ignore.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${INSERT_IGNORE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

values=""
for ((i = 1; i <= rows; i++)); do
  values+="${values:+,}(${i},'v${i}')"
done
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
CREATE TABLE \`${src_db}\`.t (id INT NOT NULL PRIMARY KEY, v VARCHAR(20)) ENGINE=InnoDB;
INSERT INTO \`${src_db}\`.t VALUES ${values};
SQL

# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
# by default: myloader enables it, as in test_mydumper.sh. TiDB accepts LOAD
# DATA LOCAL without it, and rejects the SELECT ... INTO @var that saves it.
myloader_cnf="${workdir}/myloader.cnf"
if "${mysql_cmd[@]}" -e "SELECT VERSION()" | grep -qi tidb; then
  : >"${myloader_cnf}"
else
  printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"
fi

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

# load <dir> <log> [myloader options...]
load() {
  local dir=$1 log=$2; shift 2
  "${myloader_bin}" --defaults-extra-file "${myloader_cnf}" "${conn_args[@]}" -d "${dir}" \
    -B "${src_db}:${dst_db}" -t 2 -v 3 "$@" >"${log}" 2>&1
}

# run <label> <value expected in row 1 after --insert-ignore> <mydumper options> -- <myloader options>
run() {
  local label=$1 expected_v1=$2; shift 2
  local dump_args=() load_args=()
  while [[ $# -gt 0 && "$1" != "--" ]]; do dump_args+=("$1"); shift; done
  [[ $# -gt 0 ]] && shift
  load_args=("$@")
  local dir="${workdir}/${label}" failures_before=${failures}
  mkdir -p "${dir}"
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"

  if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${dir}/dump" \
      --sync-thread-lock-mode NO_LOCK -t 2 -v 3 "${dump_args[@]}" >"${dir}/mydumper.log" 2>&1; then
    fail "${label}" "mydumper failed:"
    grep -E 'CRITICAL|ERROR' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    return
  fi
  if ! load "${dir}/dump" "${dir}/myloader.log" "${load_args[@]}"; then
    fail "${label}" "the first restore failed:"
    grep -iE 'error|critical' "${dir}/myloader.log" | head -3 | sed 's/^/       /'
    return
  fi

  "${mysql_cmd[@]}" "${dst_db}" -e "DELETE FROM t WHERE id % 3 = 0; UPDATE t SET v = 'changed' WHERE id = 1"

  # LOAD DATA LOCAL already skips duplicate keys, so only an INSERT dump fails here
  # In a subshell, so bash does not report the myloader that aborts on the error
  if [[ "${label}" == insert* ]] &&
      (load "${dir}/dump" "${dir}/myloader_again.log" --skip-create-table "${load_args[@]}") 2>/dev/null; then
    fail "${label}" "restoring again without --insert-ignore did not fail on the duplicate keys"
  fi

  if ! load "${dir}/dump" "${dir}/myloader_ignore.log" --skip-create-table --insert-ignore "${load_args[@]}"; then
    fail "${label}" "restoring again with --insert-ignore failed:"
    grep -iE 'error|critical' "${dir}/myloader_ignore.log" | head -3 | sed 's/^/       /'
    return
  fi
  local count v1
  count=$("${mysql_cmd[@]}" "${dst_db}" -e "SELECT COUNT(*) FROM t")
  v1=$("${mysql_cmd[@]}" "${dst_db}" -e "SELECT v FROM t WHERE id = 1")
  [[ "${count}" == "${rows}" ]] || fail "${label}" "${count} rows after --insert-ignore, expected ${rows}"
  [[ "${v1}" == "${expected_v1}" ]] || fail "${label}" "row 1 is '${v1}' after --insert-ignore, expected '${expected_v1}'"
  [[ ${failures} -eq ${failures_before} ]] && echo "ok   [${label}] ${count} rows, row 1 is '${v1}'"
}

run insert changed --
run insert_rows changed -- --rows 50
run load_data changed --format LOAD_DATA --
run load_data_compressed changed --format LOAD_DATA -c --
run csv changed --format CSV --
run replace v1 --replace --

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "--insert-ignore restores the missing rows and keeps the rows already in the table"
