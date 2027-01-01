#!/bin/bash
#
# myloader --stream fails when the stream is incomplete: it restored what it had
# received and ended with exit status 0. A stream is incomplete when
#   - its last file is shorter than the size in its header, or
#   - it ends without the metadata file, which mydumper sends when all the other
#     files have been sent.
# Complete streams are restored, also compressed and with NO_DELETE and
# NO_STREAM.
#
# Usage: test/test_incomplete_stream.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# INCOMPLETE_STREAM_TEST_REQUIRE_DB and INCOMPLETE_STREAM_TEST_KEEP_WORKDIR.

test_name=incomplete-stream
env_prefix=INCOMPLETE_STREAM_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=incomplete_stream_db
dst=incomplete_stream_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${dst}'"

{
  echo "DROP DATABASE IF EXISTS ${db}; CREATE DATABASE ${db}; USE ${db};"
  for t in t1 t2 t3; do
    echo "CREATE TABLE ${t} (id INT PRIMARY KEY, v VARCHAR(200)); INSERT INTO ${t} VALUES (0, REPEAT('v', 200))"
    for i in $(seq 1 1999); do echo ",(${i}, REPEAT('v', 200))"; done
    echo ";"
  done
} | "${mysql_cmd[@]}" || { echo "cannot create the source tables" >&2; exit 1; }

# dump <label> <stream mode> [mydumper options...]: writes the stream in ${workdir}/<label>
dump() {
  local label=$1 mode=$2; shift 2
  "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -v 3 -B "${db}" -o "${workdir}/${label}.dir" \
    --stream="${mode}" "$@" >"${workdir}/${label}" 2>"${workdir}/${label}.mydumper.log" ||
    { fail "${label}" "mydumper failed:"; show_log "${workdir}/${label}.mydumper.log"; finish ""; }
}
# load <label> <directory> <stream mode> <stream>
load() {
  "${mysql_cmd[@]}" -e "SET lock_wait_timeout=10; DROP DATABASE IF EXISTS ${dst}"
  # In a subshell, so bash does not report a myloader that aborts
  (cat "$4" | timeout -s KILL 60 "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -v 3 -B "${dst}" \
    -d "$2" --stream="$3" >"${workdir}/$1.log" 2>&1) 2>/dev/null
}
complete() {
  load "$1" "$2" "$3" "$4"
  local status=$? rows
  rows=$("${mysql_cmd[@]}" -e "SELECT (SELECT COUNT(*) FROM ${dst}.t1) + (SELECT COUNT(*) FROM ${dst}.t2) + (SELECT COUNT(*) FROM ${dst}.t3)" 2>&1)
  if [[ ${status} -eq 0 && "${rows}" == "6000" ]]; then
    ok "$1" "all the rows are restored"
  else
    fail "$1" "exit status ${status}, rows: ${rows}"; show_log "${workdir}/$1.log"
  fi
}
incomplete() {
  load "$1" "$2" "$3" "$4"
  local status=$?
  if [[ ${status} -eq 0 || ${status} -eq 137 ]]; then
    fail "$1" "exit status ${status}"
  elif ! grep -q "The stream is incomplete" "${workdir}/$1.log"; then
    fail "$1" "myloader failed with another error:"; show_log "${workdir}/$1.log"
  else
    ok "$1" "myloader failed"
  fi
}
# offset <stream> <file>: of the header of the file in the stream
offset() { grep -abE "^-- $2 [0-9]+$" "$1" | tail -1 | cut -d: -f1; }

dump whole TRADITIONAL
complete whole "${workdir}/whole.load" TRADITIONAL "${workdir}/whole"
complete no_delete "${workdir}/no_delete.load" NO_DELETE "${workdir}/whole"

size=$(stat -c %s "${workdir}/whole")
metadata=$(offset "${workdir}/whole" metadata)
head -c $((size * 6 / 10)) "${workdir}/whole" >"${workdir}/cut"
incomplete cut "${workdir}/cut.load" TRADITIONAL "${workdir}/cut"
# All the rows are in the next two: metadata starts after "\n"
head -c $((metadata - 1)) "${workdir}/whole" >"${workdir}/without_metadata"
incomplete without_metadata "${workdir}/without_metadata.load" TRADITIONAL "${workdir}/without_metadata"
head -c $((size - 20)) "${workdir}/whole" >"${workdir}/cut_metadata"
incomplete cut_metadata "${workdir}/cut_metadata.load" TRADITIONAL "${workdir}/cut_metadata"
head -c $((metadata + 5)) "${workdir}/whole" >"${workdir}/cut_header"
incomplete cut_header "${workdir}/cut_header.load" TRADITIONAL "${workdir}/cut_header"

# Only the names of the files are in the stream
dump names NO_STREAM_AND_NO_DELETE
head -n -1 "${workdir}/names" >"${workdir}/cut_names"
incomplete cut_names "${workdir}/names.dir" NO_STREAM_AND_NO_DELETE "${workdir}/cut_names"
complete names_no_delete "${workdir}/names.dir" NO_STREAM_AND_NO_DELETE "${workdir}/names"
complete names "${workdir}/names.dir" NO_STREAM "${workdir}/names"

if command -v gzip >/dev/null 2>&1; then
  dump gzip TRADITIONAL --compress=gzip
  complete gzip "${workdir}/gzip.load" TRADITIONAL "${workdir}/gzip"
  head -c $(($(offset "${workdir}/gzip" metadata) - 1)) "${workdir}/gzip" >"${workdir}/cut_gzip"
  incomplete cut_gzip "${workdir}/cut_gzip.load" TRADITIONAL "${workdir}/cut_gzip"
fi

finish "myloader --stream fails when the stream is incomplete"
