#!/usr/bin/env bash
# Only the secondary indexes and the constraint are added: no view, trigger or data is restored. See PR #2276.

[ "${1:-0}" -eq 0 ] || exit "$1"

fail() { echo "specific_63: $*" >&2; exit 1; }

indexes=$(mysql_replica -N -e "SELECT GROUP_CONCAT(DISTINCT INDEX_NAME ORDER BY INDEX_NAME) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='specific_63' AND TABLE_NAME='child' AND INDEX_NAME <> 'PRIMARY'")
[ "$indexes" == "idx_group_id,idx_parent_id" ] || fail "secondary indexes of child: ${indexes}"

constraints=$(mysql_replica -N -e "SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA='specific_63'")
[ "$constraints" -eq 1 ] || fail "${constraints} constraints were created"

# Neither the view nor its placeholder table is created
tables=$(mysql_replica -N -e "SELECT GROUP_CONCAT(TABLE_NAME ORDER BY TABLE_NAME) FROM information_schema.TABLES WHERE TABLE_SCHEMA='specific_63'")
[ "$tables" == "child,parent" ] || fail "tables and views: ${tables}"

triggers=$(mysql_replica -N -e "SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA='specific_63'")
[ "$triggers" -eq 0 ] || fail "${triggers} triggers were created"

rows=$(mysql_replica -N -e "SELECT COUNT(*) FROM specific_63.child")
[ "$rows" -eq 4 ] || fail "child has ${rows} rows"

exit 0
