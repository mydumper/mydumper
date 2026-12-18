#!/bin/bash
#
# Issue #2245: --partition-per-file dumps each partition into its own data
# files: db.table.X[.sub].sql holds the rows of exactly one partition, X is the
# position of the partition in the table (PARTITION_ORDINAL_POSITION - 1), and
# the table section of the metadata file maps it: partition_X = <name>.
#
# Checked:
#   - every data file holds the rows of the partition that the metadata maps
#     to its file number, and every row is dumped;
#   - an empty partition is in the metadata, without a file;
#   - a table with subpartitions;
#   - --partition-regex keeps the file numbers of the partitions it dumps;
#   - -F rotates the files of a partition into sub parts of the same number;
#   - partition-per-file in a table section of the configuration file;
#   - myloader restores the dump;
#   - without the option, --split-partitions is unchanged: no mapping in the
#     metadata and fewer files than partitions, some with several partitions.
#
# Usage: test/test_partition_per_file.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless PARTITION_PER_FILE_TEST_REQUIRE_DB=1.
# PARTITION_PER_FILE_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

set -uo pipefail

mydumper_bin="$(realpath "${1:-./mydumper}")"
myloader_bin="$(realpath "${2:-./myloader}")"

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

src_db="partition_per_file_src"
dst_db="partition_per_file_dst"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

skip()
{
  echo "Skipping partition-per-file test: $*" >&2
  [[ "${PARTITION_PER_FILE_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}

"${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1 || skip "cannot connect to ${mysql_host}:${mysql_port}"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/partition-per-file.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${PARTITION_PER_FILE_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# The compiled default configuration file must not change the behaviour tested
: >"${workdir}/empty.cnf"

# Each row holds the name of its partition in the column pname: a data file
# must only hold the name that the metadata maps to its file number.
# t:    8 RANGE partitions of 100 rows, pempty has none
# sub:  4 RANGE partitions with 2 HASH subpartitions each
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
CREATE TABLE t (id INT PRIMARY KEY, pname VARCHAR(16)) PARTITION BY RANGE (id) (
  PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN (200),
  PARTITION p2 VALUES LESS THAN (300), PARTITION pempty VALUES LESS THAN (400),
  PARTITION p4 VALUES LESS THAN (500), PARTITION p5 VALUES LESS THAN (600),
  PARTITION p6 VALUES LESS THAN (700), PARTITION p7 VALUES LESS THAN MAXVALUE);
CREATE TABLE sub (id INT PRIMARY KEY, pname VARCHAR(16)) PARTITION BY RANGE (id)
  SUBPARTITION BY HASH (id) SUBPARTITIONS 2 (
  PARTITION s0 VALUES LESS THAN (100), PARTITION s1 VALUES LESS THAN (200),
  PARTITION s2 VALUES LESS THAN (300), PARTITION s3 VALUES LESS THAN MAXVALUE);
CREATE TABLE seq (n INT PRIMARY KEY);
INSERT INTO seq VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);
INSERT INTO t SELECT a.n*100+b.n*10+c.n, CONCAT('p', a.n) FROM seq a, seq b, seq c WHERE a.n < 8 AND a.n <> 3;
INSERT INTO sub SELECT a.n*100+b.n*10+c.n, CONCAT('s', a.n) FROM seq a, seq b, seq c WHERE a.n < 4;
DROP TABLE seq;
SQL

failures=0
fail()
{
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

dump()
{
  local name="$1"
  shift
  rm -rf "${workdir}/${name}"
  if ! "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -B "${src_db}" \
       --threads 4 -o "${workdir}/${name}" "$@" >"${workdir}/${name}.log" 2>&1; then
    fail "${name}: mydumper failed"
    tail -5 "${workdir}/${name}.log" >&2
    return 1
  fi
}

# partition_X = name lines of the metadata section of a table, sorted
mapping()
{
  local dir="$1" table="$2"
  awk -v section="[\`${src_db}\`.\`${table}\`]" '
    /^\[/ { in_section = ($0 == section); next }
    in_section && /^partition_[0-9]+ = / { print $1, $3 }' "${dir}/metadata" | sort
}

# Distinct partition names in a data file
names_in_file()
{
  grep -oE "[\"'][ps](empty|[0-9]+)[\"']" "$1" | tr -d "\"'" | sort -u
}

rows_in_file()
{
  # One partition name per row
  grep -oE "[\"'][ps](empty|[0-9]+)[\"']" "$1" | wc -l
}

# check_table <dump> <table> <expected mapping> <expected rows> <expected file numbers>
check_table()
{
  local name="$1" table="$2" expected_mapping="$3" expected_rows="$4" expected_numbers="$5"
  local dir="${workdir}/${name}" got_mapping file base number partition names rows=0 numbers
  got_mapping="$(mapping "${dir}" "${table}")"
  [[ "${got_mapping}" == "${expected_mapping}" ]] ||
    fail "${name}: ${table}: metadata mapping is"$'\n'"${got_mapping}"$'\n'"expected"$'\n'"${expected_mapping}"
  for file in "${dir}/${src_db}.${table}".[0-9]*.sql; do
    [[ -e "${file}" ]] || continue
    base="$(basename "${file}")"
    number="$(cut -d. -f3 <<<"${base}")"
    partition="$(awk -v k="partition_${number}" '$1 == k { print $2 }' <<<"${got_mapping}")"
    names="$(names_in_file "${file}")"
    if [[ -z "${partition}" ]]; then
      fail "${name}: ${base} has no partition in the metadata"
    elif [[ "${names}" != "${partition}" ]]; then
      fail "${name}: ${base} is mapped to ${partition} but holds rows of: $(tr '\n' ' ' <<<"${names}")"
    fi
    rows=$((rows + $(rows_in_file "${file}")))
  done
  [[ "${rows}" == "${expected_rows}" ]] || fail "${name}: ${table}: ${rows} rows in the data files, expected ${expected_rows}"
  numbers="$(ls "${dir}" | grep -E "^${src_db}\\.${table}\\.[0-9]+(\\.[0-9]+)?\\.sql$" | cut -d. -f3 | sort -u | tr '\n' ' ')"
  [[ "${numbers}" == "${expected_numbers}" ]] || fail "${name}: ${table}: file numbers '${numbers}', expected '${expected_numbers}'"
}

t_mapping="$(printf 'partition_%05d %s\n' 0 p0 1 p1 2 p2 3 pempty 4 p4 5 p5 6 p6 7 p7)"
t_numbers="00000 00001 00002 00004 00005 00006 00007 "
sub_mapping="$(printf 'partition_%05d %s\n' 0 s0 1 s1 2 s2 3 s3)"
sub_numbers="00000 00001 00002 00003 "

# 1. --partition-per-file alone implies --split-partitions
if dump per_file --partition-per-file; then
  check_table per_file t "${t_mapping}" 700 "${t_numbers}"
  check_table per_file sub "${sub_mapping}" 400 "${sub_numbers}"
fi

# 2. With --split-partitions and --partition-regex: same file numbers
if dump regex --split-partitions --partition-per-file --partition-regex '^(p1|p5|s2)$'; then
  check_table regex t "$(printf 'partition_%05d %s\n' 1 p1 5 p5)" 200 "00001 00005 "
  check_table regex sub "$(printf 'partition_%05d %s\n' 2 s2)" 100 "00002 "
fi

# 3. -F rotates the files of a partition: X.sub files of one partition only
"${mysql_cmd[@]}" -e "INSERT INTO \`${src_db}\`.t SELECT id + 100000, 'p7' FROM \`${src_db}\`.t WHERE id < 700; INSERT INTO \`${src_db}\`.t SELECT id + 200000, 'p7' FROM \`${src_db}\`.t WHERE id >= 100000;" ||
  fail "cannot add rows to p7"
"${mysql_cmd[@]}" -e "ALTER TABLE \`${src_db}\`.t ADD COLUMN pad VARCHAR(2000) NOT NULL DEFAULT ''; UPDATE \`${src_db}\`.t SET pad = REPEAT('x', 2000);" ||
  fail "cannot pad the rows"
if dump rotate --partition-per-file -F 1; then
  check_table rotate t "${t_mapping}" 1900 "${t_numbers}"
  ls "${workdir}/rotate" | grep -qE "^${src_db}\\.t\\.00007\\.[0-9]+\\.sql$" || fail "rotate: -F 1 made no sub part for p7"
fi
"${mysql_cmd[@]}" -e "DELETE FROM \`${src_db}\`.t WHERE id >= 100000; ALTER TABLE \`${src_db}\`.t DROP COLUMN pad;" ||
  fail "cannot remove the added rows"

# 4. partition-per-file in a table section: only that table
printf '[`%s`.`sub`]\npartition-per-file=1\n' "${src_db}" >"${workdir}/per_table.cnf"
if dump per_table --defaults-extra-file="${workdir}/per_table.cnf"; then
  check_table per_table sub "${sub_mapping}" 400 "${sub_numbers}"
  [[ -z "$(mapping "${workdir}/per_table" t)" ]] || fail "per_table: t has a partition mapping"
fi

# 5. myloader restores a --partition-per-file dump
if "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -d "${workdir}/per_file" \
     -s "${src_db}" -B "${dst_db}" --threads 4 >"${workdir}/load.log" 2>&1; then
  for table in t sub; do
    src="$("${mysql_cmd[@]}" -e "SELECT COUNT(*), SUM(CRC32(CONCAT(id, pname))) FROM \`${src_db}\`.\`${table}\`")"
    dst="$("${mysql_cmd[@]}" -e "SELECT COUNT(*), SUM(CRC32(CONCAT(id, pname))) FROM \`${dst_db}\`.\`${table}\`")"
    [[ "${src}" == "${dst}" ]] || fail "restore: ${table}: source '${src}', restored '${dst}'"
  done
else
  fail "myloader failed"
  tail -5 "${workdir}/load.log" >&2
fi

# 6. Without the option --split-partitions is unchanged: the partitions of t
#    share files, and the metadata has no mapping
if dump split_only --split-partitions; then
  [[ -z "$(mapping "${workdir}/split_only" t)" ]] || fail "split_only: t has a partition mapping"
  files=0
  shared=0
  for file in "${workdir}/split_only/${src_db}.t".[0-9]*.sql; do
    [[ -e "${file}" ]] || continue
    files=$((files + 1))
    [[ "$(names_in_file "${file}" | wc -l)" -gt 1 ]] && shared=$((shared + 1))
  done
  [[ "${files}" -lt 7 && "${shared}" -gt 0 ]] ||
    fail "split_only: ${files} files, ${shared} with several partitions: expected the partitions to share files"
fi

if [[ "${failures}" -ne 0 ]]; then
  echo "partition-per-file: ${failures} failure(s)" >&2
  exit 1
fi
echo "partition-per-file passed"
