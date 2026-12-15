#!/usr/bin/env bash
# Only the rows of p1 and p3 are dumped, whatever the row estimate is. See #2451.

[ "${1:-0}" -eq 0 ] || exit "$1"

fail() { echo "specific_64: $*" >&2; exit 1; }

expected="6 7 8 9 10 16 17 18 19 20"
for table in t_rows_above_estimate t_stale_stats
do
  ids=$(cat /tmp/data/specific_64.${table}.*.sql | grep -E '^(INSERT|,\()' | grep -oE '\([0-9]+,' | tr -d '(,' | sort -n | xargs)
  [ "$ids" == "$expected" ] || fail "${table} has the rows with id: ${ids}"
done

exit 0
