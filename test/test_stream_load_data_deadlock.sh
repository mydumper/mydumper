#!/bin/bash
#
# A --stream restore of a compressed LOAD_DATA dump must not deadlock.
#
# Each loader thread opens the .sql file of a chunk, which takes one of the
# decompressor slots (as many as the threads, 4 at least), and waits with it
# for the chunk's .dat file to be signalled as received. The .dat files were
# signalled by the file-type workers, which also decompress the -schema.sql
# files to parse them: when the loaders held every slot, those workers waited
# for a slot, never signalled the .dat files, and the restore hung forever.
#
# The stream is rebuilt from the dump in the order that makes it happen:
#   1. the schemas of t1..t4 and their LOAD DATA .sql files, followed by a
#      filler file cut short, so myloader parses all of it (it reads the
#      stream in 1MB blocks) and its 4 loaders wait on the .dat files
#   2. a pause, then the schemas of t5..t8, every .dat file and the rest
# The restore must finish with every row. Then the same stream without one
# .dat file must make myloader fail, not wait for it forever.
#
# Usage: test/test_stream_load_data_deadlock.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless STREAM_LOAD_DATA_TEST_REQUIRE_DB=1. STREAM_LOAD_DATA_TEST_KEEP_WORKDIR=1
# keeps the dump, the streams and the logs.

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

src_db="stream_load_data_src"
dst_db="stream_load_data_dst"
tables=8
rows=200
# Seconds a restore may take before it is considered hung
restore_timeout=60

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping stream LOAD DATA deadlock test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${STREAM_LOAD_DATA_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-stream-load-data.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${STREAM_LOAD_DATA_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

{
  echo "DROP DATABASE IF EXISTS \`${src_db}\`; CREATE DATABASE \`${src_db}\`; USE \`${src_db}\`;"
  for i in $(seq 1 "${tables}"); do
    echo "CREATE TABLE t${i} (id INT PRIMARY KEY, v VARCHAR(20), KEY (v));"
    for r in $(seq 1 "${rows}"); do
      echo "INSERT INTO t${i} VALUES (${r}, 'v${r}');"
    done
  done
} | "${mysql_cmd[@]}" || { echo "cannot create the source tables" >&2; exit 1; }

# NO_DELETE keeps every streamed file, metadata.header included, in the dump directory
dump="${workdir}/dump"
if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" --format=LOAD_DATA -c ZSTD --threads 4 \
     --stream=NO_DELETE -o "${dump}" >"${workdir}/mydumper.stream" 2>"${workdir}/mydumper.log"; then
  echo "mydumper failed:" >&2
  tail -5 "${workdir}/mydumper.log" >&2
  exit 1
fi
for f in metadata metadata.header metadata.partial.0 "${src_db}-schema-create.sql.zst"; do
  [[ -f "${dump}/${f}" ]] || { echo "the dump has no ${f}" >&2; exit 1; }
done
for i in $(seq 1 "${tables}"); do
  for f in "${src_db}.t${i}-schema.sql.zst" "${src_db}.t${i}.00000.sql.zst" "${src_db}.t${i}.00000.dat.zst"; do
    [[ -f "${dump}/${f}" ]] || { echo "the dump has no ${f}" >&2; exit 1; }
  done
done

emit() {
  local f
  for f in "$@"; do
    printf '\n-- %s %s\n' "$(basename "${f}")" "$(stat -c %s "${f}")"
    cat "${f}"
  done
}

# write_stream [.dat file to leave out]
write_stream() {
  local skip="${1:-}" i f filler_size=1500000
  local first=() second=() data=()
  for i in $(seq 1 "${tables}"); do
    if (( i <= 4 )); then
      first+=("${dump}/${src_db}.t${i}-schema.sql.zst")
    else
      second+=("${dump}/${src_db}.t${i}-schema.sql.zst")
    fi
  done
  for f in "${dump}/${src_db}".t*.00000.dat.zst; do
    [[ "$(basename "${f}")" == "${skip}" ]] || second+=("${f}")
  done
  for i in $(seq 1 "${tables}"); do
    if (( i <= 4 )); then
      data+=("${dump}/${src_db}.t${i}.00000.sql.zst")
    else
      second+=("${dump}/${src_db}.t${i}.00000.sql.zst")
    fi
  done
  emit "${dump}/metadata.header" "${dump}/${src_db}-schema-create.sql.zst" "${first[@]}" \
       "${dump}/metadata.partial.0" "${data[@]}"
  printf '\n-- zz_filler.txt %s\n' "$((filler_size + 1))"
  head -c 1100000 /dev/zero | tr '\0' '#'
  sleep 4
  head -c "$((filler_size - 1100000))" /dev/zero | tr '\0' '#'
  echo
  emit "${second[@]}" "${dump}/metadata"
}

# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
# by default: myloader enables it, as in test_mydumper.sh
myloader_cnf="${workdir}/myloader.cnf"
printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"

# restore <name> [.dat file to leave out]; sets restore_rc, its log is ${workdir}/<name>.log
restore() {
  local name="$1"
  shift
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"
  mkdir -p "${workdir}/${name}.fifo"
  # In a subshell, so bash does not report a myloader killed by a signal
  (write_stream "$@" | timeout -s KILL "${restore_timeout}" "${myloader_bin}" \
    --defaults-extra-file "${myloader_cnf}" "${conn_args[@]}" \
    --threads 4 --stream -d "${workdir}/${name}.load" --fifodir "${workdir}/${name}.fifo" \
    -B "${src_db}:${dst_db}" >"${workdir}/${name}.log" 2>&1) 2>/dev/null
  restore_rc=$?
}

failures=0

restore complete
if [[ "${restore_rc}" -eq 137 ]]; then
  echo "FAIL: myloader hung restoring the stream (killed after ${restore_timeout}s)" >&2
  failures=$((failures + 1))
elif [[ "${restore_rc}" -ne 0 ]]; then
  echo "FAIL: myloader exited with ${restore_rc} restoring the stream" >&2
  tail -5 "${workdir}/complete.log" >&2
  failures=$((failures + 1))
else
  for i in $(seq 1 "${tables}"); do
    # Keep stderr out of the count: the MariaDB 11+ client warns there
    # ("Deprecated program name", "--ssl-verify-server-cert is disabled")
    count="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${dst_db}\`.t${i}" 2>"${workdir}/count.err")"
    if [[ "${count}" != "${rows}" ]]; then
      echo "FAIL: ${dst_db}.t${i} has ${count} rows, expected ${rows}" >&2
      cat "${workdir}/count.err" >&2
      failures=$((failures + 1))
    fi
  done
fi

missing="${src_db}.t2.00000.dat.zst"
restore missing "${missing}"
if [[ "${restore_rc}" -eq 137 ]]; then
  echo "FAIL: myloader hung waiting for ${missing}, which the stream does not have (killed after ${restore_timeout}s)" >&2
  failures=$((failures + 1))
elif [[ "${restore_rc}" -eq 0 ]]; then
  echo "FAIL: myloader succeeded although the stream does not have ${missing}" >&2
  failures=$((failures + 1))
elif ! grep -q "the stream ended without ${missing}" "${workdir}/missing.log"; then
  echo "FAIL: myloader exited with ${restore_rc}, but not because ${missing} is missing:" >&2
  tail -5 "${workdir}/missing.log" >&2
  failures=$((failures + 1))
fi

if [[ "${failures}" -ne 0 ]]; then
  echo "stream LOAD DATA deadlock test: ${failures} failure(s)" >&2
  exit 1
fi
echo "stream LOAD DATA deadlock test passed"
