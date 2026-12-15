#!/usr/bin/env bash
# split-partitions and partition_regex per table. See #2451.

[ "${1:-0}" -eq 0 ] || exit "$1"

fail() { echo "specific_65: $*" >&2; exit 1; }

# check <table> <number of INSERT statements> <ids of the rows>
check() {
  local table="$1" inserts ids
  inserts=$(cat /tmp/data/specific_65.${table}.*.sql | grep -c '^INSERT')
  ids=$(cat /tmp/data/specific_65.${table}.*.sql | grep -E '^(INSERT|,\()' | grep -oE '\([0-9]+,' | tr -d '(,' | sort -n | xargs)
  [ "$inserts" -eq "$2" ] || fail "${table} has ${inserts} INSERT statements, expected $2"
  [ "$ids" == "$3" ] || fail "${table} has the rows with id: ${ids}"
}

all="1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20"
check t_split_all 4 "$all"
check t_split_regex 2 "6 7 8 9 10 16 17 18 19 20"
check t_no_split 1 "$all"
check t_no_split_regex 2 "1 2 3 4 5 11 12 13 14 15"

exit 0
