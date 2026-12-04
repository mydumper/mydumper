#!/usr/bin/env bash
# Shared check_myloader.sh of the --enable-binlog tests (issue #2293).
# Usage: binlog_check.sh <case> <myloader exit code> written|not_written
# Compares the binary log position recorded by binlog_pre.sh with the current
# one: the restore must, or must not, have been written to the binary log.
case=$1
error=${2:-0}
expected=$3
[ "$error" -eq 0 ] || exit "$error"

before=$(cat "/tmp/$case.binlog_position" 2>/dev/null)
after=$(bash "$(dirname "$0")/binlog_position.sh")
if [ -z "$before" ] || [ -z "$after" ]; then
  echo "$case: the server writes no binary log, skipping the check"
  exit 0
fi

rows=$(type mysql_replica >/dev/null 2>&1 && mysql_replica -N -e "SELECT COUNT(*) FROM $case.t" || mysql -N -e "SELECT COUNT(*) FROM $case.t")
if [ "$rows" != "3" ]; then
  echo "$case: restored $rows of 3 rows" >&2
  exit 1
fi

if [ "$before" = "$after" ]; then
  actual=not_written
else
  actual=written
fi
if [ "$actual" != "$expected" ]; then
  echo "$case: the restore was $actual to the binary log, expected $expected ($before -> $after)" >&2
  exit 1
fi
echo "$case: the restore was $actual to the binary log, as expected"
exit 0
