#!/bin/bash
#
# Issue #932: mydumper --system-versioning-history dumps the history of the
# MariaDB system-versioned tables, and myloader restores it with
# system_versioning_insert_history (MariaDB 10.11+).
#
# Source tables:
#   - implicit ROW_START/ROW_END, rows updated and deleted;
#   - explicit, invisible period columns;
#   - a column WITHOUT SYSTEM VERSIONING;
#   - a string primary key whose rows are all deleted (history only);
#   - PARTITION BY SYSTEM_TIME;
#   - quoted names (space and backtick) in the table and period columns;
#   - a table that is not system-versioned.
# Each table must come back with every row of FOR SYSTEM_TIME ALL, with the
# same ROW START and ROW END, for INSERT, LOAD_DATA and CSV dumps, with --rows
# and --split-partitions. Without the option the dump holds only the current
# rows, as before.
#
# Usage: test/test_system_versioning_history.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable or
# is not MariaDB 10.11 or newer, unless SYSTEM_VERSIONING_TEST_REQUIRE_DB=1.
# SYSTEM_VERSIONING_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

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

src_db="system_versioning_src"
dst_db="system_versioning_dst"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

skip()
{
  echo "Skipping system-versioning history test: $*" >&2
  [[ "${SYSTEM_VERSIONING_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

version="$("${mysql_cmd[@]}" -e "SELECT VERSION()" 2>/dev/null)" || skip "cannot connect to ${mysql_host}:${mysql_port}"
[[ "${version}" == *MariaDB* ]] || skip "${version} is not MariaDB"
supported="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM information_schema.GLOBAL_VARIABLES WHERE VARIABLE_NAME='SYSTEM_VERSIONING_INSERT_HISTORY'")"
[[ "${supported}" == "1" ]] || skip "${version} has no system_versioning_insert_history"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/system-versioning-history.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${SYSTEM_VERSIONING_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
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
CREATE TABLE implicit_cols (id INT PRIMARY KEY, v VARCHAR(10)) WITH SYSTEM VERSIONING;
INSERT INTO implicit_cols VALUES (1,'a'),(2,'b'),(3,'c');
UPDATE implicit_cols SET v='aa' WHERE id=1;
DELETE FROM implicit_cols WHERE id=3;
UPDATE implicit_cols SET v='aaa' WHERE id=1;
CREATE TABLE explicit_cols (id INT PRIMARY KEY, v INT,
  rs TIMESTAMP(6) GENERATED ALWAYS AS ROW START INVISIBLE,
  re TIMESTAMP(6) GENERATED ALWAYS AS ROW END INVISIBLE,
  PERIOD FOR SYSTEM_TIME(rs, re)) WITH SYSTEM VERSIONING;
INSERT INTO explicit_cols VALUES (1,1),(2,2);
UPDATE explicit_cols SET v=v+1;
CREATE TABLE without_col (id INT, v INT WITHOUT SYSTEM VERSIONING, w INT) WITH SYSTEM VERSIONING;
INSERT INTO without_col VALUES (1,1,1);
UPDATE without_col SET w=2;
UPDATE without_col SET v=5;
CREATE TABLE history_only (k VARCHAR(20) PRIMARY KEY, v INT) WITH SYSTEM VERSIONING;
INSERT INTO history_only VALUES ('a',1),('b',2);
UPDATE history_only SET v=v+10;
DELETE FROM history_only;
CREATE TABLE partitioned (id INT PRIMARY KEY, v INT) WITH SYSTEM VERSIONING
  PARTITION BY SYSTEM_TIME (PARTITION p_hist HISTORY, PARTITION p_cur CURRENT);
INSERT INTO partitioned VALUES (1,1),(2,2),(3,3);
UPDATE partitioned SET v=v+1;
DELETE FROM partitioned WHERE id=2;
CREATE TABLE \`odd name\` (id INT PRIMARY KEY, \`we\`\`ird\` INT,
  s TIMESTAMP(6) AS ROW START, \`e\`\`nd\` TIMESTAMP(6) AS ROW END,
  PERIOD FOR SYSTEM_TIME(s, \`e\`\`nd\`)) WITH SYSTEM VERSIONING;
INSERT INTO \`odd name\` (id, \`we\`\`ird\`) VALUES (1,1);
UPDATE \`odd name\` SET \`we\`\`ird\`=2;
CREATE TABLE not_versioned (id INT PRIMARY KEY, v INT);
INSERT INTO not_versioned VALUES (1,1),(2,2);
SQL

# table|query: every row with its ROW START and ROW END
queries=(
  "implicit_cols|SELECT id, v, ROW_START, ROW_END FROM implicit_cols FOR SYSTEM_TIME ALL ORDER BY id, ROW_START"
  "explicit_cols|SELECT id, v, rs, re FROM explicit_cols FOR SYSTEM_TIME ALL ORDER BY id, rs"
  "without_col|SELECT id, v, w, ROW_START, ROW_END FROM without_col FOR SYSTEM_TIME ALL ORDER BY ROW_START"
  "history_only|SELECT k, v, ROW_START, ROW_END FROM history_only FOR SYSTEM_TIME ALL ORDER BY k, ROW_START"
  "partitioned|SELECT id, v, ROW_START, ROW_END FROM partitioned FOR SYSTEM_TIME ALL ORDER BY id, ROW_START"
  "odd name|SELECT id, \`we\`\`ird\`, s, \`e\`\`nd\` FROM \`odd name\` FOR SYSTEM_TIME ALL ORDER BY id, s"
  "not_versioned|SELECT id, v FROM not_versioned ORDER BY id"
)

failures=0
fail()
{
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

# run_case <name> <mydumper options...>
run_case()
{
  local name="$1"
  shift
  local dump="${workdir}/${name}"
  if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${dump}" --system-versioning-history "$@" \
      >"${dump}.mydumper.log" 2>&1; then
    fail "${name}: mydumper failed: $(tail -3 "${dump}.mydumper.log")"
    return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  if ! "${myloader_bin}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o >"${dump}.myloader.log" 2>&1; then
    fail "${name}: myloader failed: $(tail -3 "${dump}.myloader.log")"
    return
  fi
  local entry table query expected got
  for entry in "${queries[@]}"; do
    table="${entry%%|*}"
    query="${entry#*|}"
    expected="$("${mysql_cmd[@]}" -D "${src_db}" -e "${query}" 2>&1)"
    got="$("${mysql_cmd[@]}" -D "${dst_db}" -e "${query}" 2>&1)"
    if [[ "${expected}" != "${got}" ]]; then
      fail "${name}: ${table} differs"$'\n'"expected:"$'\n'"${expected}"$'\n'"got:"$'\n'"${got}"
    fi
  done
  echo "${name}: done"
}

run_case insert
run_case rows -r 1
run_case split_partitions --split-partitions -r 1
run_case load_data --format LOAD_DATA
run_case csv --format CSV

# Without the option, only the current rows are dumped, as before.
plain="${workdir}/plain"
if "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${plain}" >"${plain}.mydumper.log" 2>&1; then
  if grep -q "ROW_START\|system_versioning_history" "${plain}"/*.sql "${plain}/metadata"; then
    fail "plain: the dump without --system-versioning-history holds the history"
  fi
  if [[ -e "${plain}/${src_db}.history_only.00000.sql" ]]; then
    fail "plain: history_only has rows without --system-versioning-history"
  fi
else
  fail "plain: mydumper failed: $(tail -3 "${plain}.mydumper.log")"
fi

if [[ "${failures}" -gt 0 ]]; then
  echo "${failures} failure(s)" >&2
  exit 1
fi
echo "PASS"
