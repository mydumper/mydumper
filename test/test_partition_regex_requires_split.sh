#!/bin/bash
# The global --partition-regex only filters the partitions that
# --split-partitions dumps: without it, mydumper must fail at startup instead
# of dumping every partition. A partition_regex in a table section of the
# configuration file is valid without --split-partitions. See #2451.
#
# Needs no server: the checks run before mydumper connects, and the
# connection of the valid cases goes to a closed port.
#
# Usage: test/test_partition_regex_requires_split.sh <mydumper>
set -uo pipefail

mydumper_bin="$(realpath "${1:-./mydumper}")"
message="--partition-regex requires --split-partitions"

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
cd "$workdir"

failures=0

# run <name> <expected: error|no_error> <config file content> [options...]
run() {
  local name="$1" expected="$2" cnf="$3" output rc
  shift 3
  printf '%b' "$cnf" >"$workdir/mydumper.cnf"
  rm -rf "$workdir/out"
  output="$("$mydumper_bin" --defaults-extra-file="$workdir/mydumper.cnf" --host 127.0.0.1 --port 1 \
    --outputdir "$workdir/out" "$@" 2>&1)"
  rc=$?
  if [ "$expected" == "error" ]; then
    if [ "$rc" -eq 0 ] || ! grep -q -- "$message" <<<"$output"; then
      echo "FAIL: ${name}: expected the error, got exit code ${rc}" >&2
      echo "$output" | tail -3 >&2
      failures=$((failures + 1))
    fi
  elif grep -q -- "$message" <<<"$output"; then
    echo "FAIL: ${name}: unexpected error" >&2
    echo "$output" | tail -3 >&2
    failures=$((failures + 1))
  fi
}

run "global regex on the command line" error '[mydumper]\n' --partition-regex '(p1|p3)'
run "global regex in [mydumper]" error '[mydumper]\npartition-regex=(p1|p3)\n'
run "global regex, split-partitions only per table" error \
  '[mydumper]\npartition-regex=(p1|p3)\n\n[`db`.`t`]\nsplit-partitions=1\n'
run "global regex and --split-partitions" no_error '[mydumper]\n' --partition-regex '(p1|p3)' --split-partitions
run "global regex and --partition-per-file" no_error '[mydumper]\n' --partition-regex '(p1|p3)' --partition-per-file
run "global regex and partition-per-file in [mydumper]" no_error '[mydumper]\npartition-regex=(p1|p3)\npartition-per-file=1\n'
run "global regex and split-partitions in [mydumper]" no_error '[mydumper]\npartition-regex=(p1|p3)\nsplit-partitions=1\n'
run "per table partition_regex only" no_error '[mydumper]\n\n[`db`.`t`]\npartition_regex=(p1|p3)\n'

if [ "$failures" -ne 0 ]; then
  echo "partition-regex requires split-partitions: $failures failure(s)" >&2
  exit 1
fi
echo "partition-regex requires split-partitions passed"
