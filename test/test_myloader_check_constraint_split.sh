#!/bin/bash
#
# myloader with tables that have FOREIGN KEY and/or CHECK constraints (#2326).
#
# myloader keeps the CHECK constraints in the CREATE TABLE and only moves the
# FOREIGN KEY constraints to the ALTER TABLE ... ADD CONSTRAINT run after the
# data load: adding a CHECK constraint afterwards rebuilds the table.
# For each table (FOREIGN KEY + CHECK, FOREIGN KEY only, CHECK only) the
# restored SHOW CREATE TABLE must match the source and every row must be
# loaded. myloader must run a constraints job only for the tables that have a
# FOREIGN KEY. With --skip-constraints neither kind of constraint is restored.
#
# Usage: test/test_myloader_check_constraint_split.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable or
# does not enforce CHECK constraints, unless CHECK_SPLIT_TEST_REQUIRE_DB=1.
# CHECK_SPLIT_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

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

src_db="myloader_check_split_src"
dst_db="myloader_check_split_dst"
rows=200

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

skip() {
  echo "Skipping myloader CHECK constraint split test: $1" >&2
  [[ "${CHECK_SPLIT_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

"${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1 || skip "cannot connect to ${mysql_host}:${mysql_port}"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/myloader-check-split.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${CHECK_SPLIT_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

parent_values="" child_values=""
for ((i = 1; i <= rows; i++)); do
  parent_values+="${parent_values:+,}(${i})"
  child_values+="${child_values:+,}(${i},$(( (i % 50) + 1 )),${i})"
done
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE parent (id INT NOT NULL PRIMARY KEY) ENGINE=InnoDB;
CREATE TABLE t_fk_check (id INT NOT NULL PRIMARY KEY, p INT, v INT, KEY k_v (v),
  CONSTRAINT t_fk_check_fk FOREIGN KEY (p) REFERENCES parent (id),
  CONSTRAINT t_fk_check_chk CHECK (v > 0)) ENGINE=InnoDB;
CREATE TABLE t_fk (id INT NOT NULL PRIMARY KEY, p INT, v INT, KEY k_v (v),
  CONSTRAINT t_fk_fk FOREIGN KEY (p) REFERENCES parent (id)) ENGINE=InnoDB;
CREATE TABLE t_check (id INT NOT NULL PRIMARY KEY, p INT, v INT, KEY k_v (v),
  CONSTRAINT t_check_chk CHECK (v > 0), CONSTRAINT t_check_chk2 CHECK (p < 1000)) ENGINE=InnoDB;
INSERT INTO parent VALUES ${parent_values};
INSERT INTO t_fk_check VALUES ${child_values};
INSERT INTO t_fk VALUES ${child_values};
INSERT INTO t_check VALUES ${child_values};
SQL

# Servers that parse but ignore CHECK (MySQL < 8.0.16) do not show it
"${mysql_cmd[@]}" "${src_db}" -e "SHOW CREATE TABLE t_check" | grep -q CHECK ||
  skip "the server does not support CHECK constraints"

tables=(parent t_fk_check t_fk t_check)

myloader_cnf="${workdir}/myloader.cnf"
printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

dump="${workdir}/dump"
if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${dump}" \
    --sync-thread-lock-mode NO_LOCK -t 2 -v 3 >"${workdir}/mydumper.log" 2>&1; then
  echo "mydumper failed:" >&2
  grep -E 'CRITICAL|ERROR' "${workdir}/mydumper.log" | tail -3 >&2
  exit 1
fi

# show_create <db> <table>: SHOW CREATE TABLE without AUTO_INCREMENT=
show_create() {
  "${mysql_cmd[@]}" --raw "$1" -e "SHOW CREATE TABLE \`$2\`" | cut -f2- | sed -E 's/ AUTO_INCREMENT=[0-9]+//'
}

# run <label> <skip constraints: 0|1> <skip indexes: 0|1> [myloader options...]
run() {
  local label=$1 skip_constraints=$2 skip_indexes=$3; shift 3
  local log="${workdir}/myloader_${label}.log" failures_before=${failures} t
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"
  if ! "${myloader_bin}" --defaults-extra-file "${myloader_cnf}" "${conn_args[@]}" -d "${dump}" \
      -B "${dst_db}" -t 2 -v 3 "$@" >"${log}" 2>&1; then
    fail "${label}" "myloader failed:"
    grep -iE 'error|critical' "${log}" | head -3 | sed 's/^/       /'
    return
  fi
  for t in "${tables[@]}"; do
    local src dst count
    src=$(show_create "${src_db}" "${t}")
    # --skip-indexes drops k_v, the index the FOREIGN KEY needs is created again
    [[ ${skip_indexes} -eq 1 ]] && src=$(grep -v '^  KEY `k_v`' <<<"${src}")
    dst=$(show_create "${dst_db}" "${t}")
    if [[ ${skip_constraints} -eq 1 ]]; then
      grep -q "CONSTRAINT" <<<"${dst}" && fail "${label}" "${t} has constraints with --skip-constraints"
    elif [[ "${src}" != "${dst}" ]]; then
      fail "${label}" "SHOW CREATE TABLE ${t} differs:"
      diff <(echo "${src}") <(echo "${dst}") | sed 's/^/       /'
    fi
    count=$("${mysql_cmd[@]}" "${dst_db}" -e "SELECT COUNT(*) FROM \`${t}\`")
    [[ "${count}" == "${rows}" ]] || fail "${label}" "${t} has ${count} rows, expected ${rows}"
  done
  if [[ ${skip_constraints} -eq 0 ]]; then
    # Only the tables with a FOREIGN KEY get a constraints job
    for t in t_fk_check t_fk; do
      grep -qE "restoring constraints ${dst_db}\.${t} " "${log}" ||
        fail "${label}" "no constraints job for ${t}"
    done
    grep -qE "restoring constraints ${dst_db}\.t_check " "${log}" &&
      fail "${label}" "a constraints job ran for t_check: its CHECK constraints were not kept in the CREATE TABLE"
  fi
  [[ ${failures} -eq ${failures_before} ]] && echo "ok   [${label}]"
}

run default 0 0
run optimize_keys_per_table 0 0 --optimize-keys AFTER_IMPORT_PER_TABLE
run optimize_keys_all_tables 0 0 --optimize-keys AFTER_IMPORT_ALL_TABLES
run skip_indexes 0 1 --skip-indexes
run skip_constraints 1 0 --skip-constraints

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "CHECK constraints stay in CREATE TABLE, FOREIGN KEY constraints are added after the data load"
