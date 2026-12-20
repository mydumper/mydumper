#!/bin/bash
#
# A --stream restore removes each -schema-create.sql file once (issue #2467).
#
# A database whose name can not be a filename is dumped as
# mydumper_<n>-schema-create.sql, and myloader opens the file to read the
# name. In --stream mode, opening a file removes it. With -B, myloader does
# not run the file and removed it again, which failed and logged
# "Remove failed: ...mydumper_0-schema-create.sql". Each restore, with and
# without -B and with and without compression, must have every row, no
# "Remove failed" in its log, and no schema-create file left behind (unless
# --stream=NO_DELETE keeps them all).
#
# Usage: test/test_stream_schema_create_remove.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless STREAM_SCHEMA_CREATE_TEST_REQUIRE_DB=1.
# STREAM_SCHEMA_CREATE_TEST_KEEP_WORKDIR=1 keeps the logs.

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

# The '.' makes mydumper write mydumper_0-schema-create.sql
dotted_db="stream_schema.create_src"
plain_db="stream_schema_create_src"
dst_db="stream_schema_create_dst"
rows=3

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping stream schema-create remove test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${STREAM_SCHEMA_CREATE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-stream-schema-create.XXXXXX")"
drop_all() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dotted_db}\`; DROP DATABASE IF EXISTS \`${plain_db}\`;
                        DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
}
cleanup() {
  drop_all
  if [[ "${STREAM_SCHEMA_CREATE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# The settings of /etc/mydumper.cnf (or another default file) are not part of the test
empty_cnf="${workdir}/empty.cnf"
: >"${empty_cnf}"

drop_all
for db in "${dotted_db}" "${plain_db}"; do
  "${mysql_cmd[@]}" -e "CREATE DATABASE \`${db}\`; CREATE TABLE \`${db}\`.t (id INT PRIMARY KEY);
                        INSERT INTO \`${db}\`.t VALUES (1), (2), (3);" ||
    { echo "cannot create ${db}" >&2; exit 1; }
done

failures=0
n=0

# check_restore <source db> <-B target, empty for none> <compression, empty for none> <stream mode>
check_restore() {
  local src="$1" target="$2" compress="$3" mode="$4"
  local restored="${target:-${src}}" name dump_args=() load_args=()
  n=$((n + 1))
  name="${src} -B '${target}' -c '${compress}' --stream=${mode}"
  [[ -n "${compress}" ]] && dump_args+=(-c "${compress}")
  [[ -n "${target}" ]] && load_args+=(-B "${target}")
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"
  # Without -B the backup goes back into its source database, which -o
  # overwrites: the stream is read while it is dumped

  "${mydumper_bin}" --defaults-file "${empty_cnf}" "${conn_args[@]}" -B "${src}" "${dump_args[@]}" \
    --stream -o "${workdir}/dump${n}" 2>"${workdir}/mydumper${n}.log" |
    "${myloader_bin}" --defaults-file "${empty_cnf}" "${conn_args[@]}" --stream="${mode}" \
      "${load_args[@]}" -o -d "${workdir}/load${n}" --fifodir "${workdir}/fifo${n}" \
      >"${workdir}/myloader${n}.log" 2>&1
  local rc=("${PIPESTATUS[@]}")
  if [[ "${rc[0]}" -ne 0 || "${rc[1]}" -ne 0 ]]; then
    echo "FAIL [${name}]: mydumper exited with ${rc[0]}, myloader with ${rc[1]}" >&2
    tail -5 "${workdir}/mydumper${n}.log" "${workdir}/myloader${n}.log" >&2
    failures=$((failures + 1))
    return
  fi
  if grep "Remove failed" "${workdir}/myloader${n}.log" >&2; then
    echo "FAIL [${name}]: myloader logged 'Remove failed'" >&2
    failures=$((failures + 1))
  fi
  local left
  # A --stream restore may remove its directory at the end
  left="$(ls "${workdir}/load${n}" 2>/dev/null | grep -- '-schema-create\.sql')"
  if [[ "${mode}" == "NO_DELETE" && -z "${left}" ]]; then
    echo "FAIL [${name}]: --stream=NO_DELETE did not keep the schema-create file" >&2
    failures=$((failures + 1))
  elif [[ "${mode}" != "NO_DELETE" && -n "${left}" ]]; then
    echo "FAIL [${name}]: the schema-create file was not removed: ${left}" >&2
    failures=$((failures + 1))
  fi
  local count
  count="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${restored}\`.t" 2>"${workdir}/count.err")"
  if [[ "${count}" != "${rows}" ]]; then
    echo "FAIL [${name}]: ${restored}.t has '${count}' rows, expected ${rows}" >&2
    cat "${workdir}/count.err" >&2
    failures=$((failures + 1))
  fi
}

for src in "${dotted_db}" "${plain_db}"; do
  for compress in "" ZSTD; do
    for target in "${dst_db}" ""; do
      check_restore "${src}" "${target}" "${compress}" TRADITIONAL
    done
  done
  check_restore "${src}" "${dst_db}" "" NO_DELETE
done

if [[ "${failures}" -ne 0 ]]; then
  echo "stream schema-create remove test: ${failures} failure(s)" >&2
  exit 1
fi
echo "stream schema-create remove test passed"
