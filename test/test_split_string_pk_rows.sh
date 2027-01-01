#!/bin/bash
#
# --split-string-pk must dump every row of the tables whose string primary key
# it splits (issue #2430).
#
# Three bugs lost rows, and the dump ended successfully:
#   - the lower bound of a chunk was freed while the chunk still used it, so
#     the chunk started at whatever reused that memory, or the server could
#     not convert it
#   - the upper bound of a chunk was its last prefix with 1 added to its last
#     byte, which is one in binary order only: with utf8mb4_0900_ai_ci, ':'
#     sorts before '5', so the chunk from '5' to '9' had no rows
#   - the queries that find the prefixes did not escape them, so a prefix
#     with a backslash or a quote made them fail, which was taken as no more
#     prefixes
# And another one: the number of the file of each chunk had one more bit than
# the previous one, so after 53 chunks they had the same number, and wrote on
# the same file (#2490). The metadata had the rows that were lost.
# The metadata planner, which --string-pk-planner=auto uses from 1,000,000
# rows, lost more: its chunks were the keys that start with a letter, a digit,
# '_' or '-', so the keys that start with anything else, like '/' or a Cyrillic
# letter, the empty ones, and the ones like 'j.smith' when it splits on the
# second character, were in no chunk.
# The tables have keys that are split on their first character, in several
# collations: hexadecimal digits, mixed case, punctuation, LIKE wildcards, the
# escape character, quotes and accents, and a string and integer key, and for
# the planner also mail addresses, bytes, NULLs, integers and an ENUM. Each
# dump must succeed, have the rows of the source in its metadata, and restore
# to tables with the checksums of the source.
#
# Usage: test/test_split_string_pk_rows.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless SPLIT_STRING_PK_TEST_REQUIRE_DB=1. SPLIT_STRING_PK_TEST_KEEP_WORKDIR=1
# keeps the dumps and logs.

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
           --batch --skip-column-names --default-character-set=utf8mb4)

src_db="split_string_pk_src"
dst_db="split_string_pk_dst"
rows=20000
tables=(hex_ai hex_bin mixed_ai mixed_cs punct_l1 special comp many)
planner_tables=(mail bytes nulls ints enums)

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping split string PK rows test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${SPLIT_STRING_PK_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi
# MySQL 8.0+ and MariaDB 11.4+ have these collations
for collation in utf8mb4_0900_ai_ci utf8mb4_0900_as_cs; do
  if ! "${mysql_cmd[@]}" -e "SELECT _utf8mb4 'a' COLLATE ${collation}" >/dev/null 2>&1; then
    echo "Skipping split string PK rows test: the server has no ${collation} collation" >&2
    exit 0
  fi
done

workdir="$(mktemp -d "${TMPDIR:-/tmp}/mydumper-split-string-pk.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${SPLIT_STRING_PK_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

"${mysql_cmd[@]}" <<SQL >/dev/null || { echo "cannot create the source tables" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\`;
USE \`${src_db}\`;
-- Numbered from a table of digits: the depth of a recursive CTE is a variable
-- of MySQL that MariaDB names differently
CREATE TABLE digits (d INT NOT NULL PRIMARY KEY);
INSERT INTO digits VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9);
CREATE TABLE n (n INT PRIMARY KEY);
INSERT INTO n SELECT n FROM
  (SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d + 10000 * f.d AS n
   FROM digits a, digits b, digits c, digits e, digits f) numbers
  WHERE n <= ${rows};
DROP TABLE digits;
CREATE TABLE hex_ai (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
-- Not MD5(), which MySQL 9 can lack
INSERT INTO hex_ai SELECT CONCAT(LOWER(LPAD(HEX(CRC32(n)), 8, '0')), n), n FROM n;
CREATE TABLE hex_bin (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
INSERT INTO hex_bin SELECT k, v FROM hex_ai;
-- With a case-insensitive collation 'A1' and 'a2' share the prefix 'a'
CREATE TABLE mixed_ai (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO mixed_ai SELECT CONCAT(IF(n % 2, UPPER(CHAR(97 + n % 26)), CHAR(97 + n % 26)), IF(n % 3, UPPER(CHAR(97 + (n DIV 26) % 26)), CHAR(97 + (n DIV 26) % 26)), n), n FROM n;
CREATE TABLE mixed_cs (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;
INSERT INTO mixed_cs SELECT k, v FROM mixed_ai;
-- First characters from '0' to 'z', with ':', '@', '[', '\\\\', '_' and '\`'
CREATE TABLE punct_l1 (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET latin1 COLLATE latin1_swedish_ci;
INSERT INTO punct_l1 SELECT CONCAT(CHAR(48 + n % 75), LOWER(HEX(CRC32(n))), n), n FROM n;
CREATE TABLE special (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO special SELECT CONCAT(ELT(1 + n % 10, '%', '_', '\\\\', '''', 'é', 'E', 'f', '9', 'Z', 'z'), ELT(1 + (n DIV 10) % 4, '%', '_', 'a', '9'), n), n FROM n;
CREATE TABLE comp (s VARCHAR(40) NOT NULL, i INT NOT NULL, v INT, PRIMARY KEY (s, i)) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO comp SELECT CONCAT(LOWER(HEX(CRC32(n DIV 4))), n DIV 4), n % 4, n FROM n;
-- 600 first characters: many more chunks than bits in the number of a file
CREATE TABLE many (k VARCHAR(40) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
INSERT INTO many SELECT CONCAT(CHAR(19968 + n % 600 USING utf16), n), n FROM n;
CREATE TABLE mail (k VARCHAR(80) NOT NULL PRIMARY KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO mail SELECT CONCAT(CHAR(97 + n % 26), ELT(1 + n % 4, '.', '', '+', ' '), LOWER(HEX(CRC32(n))), n, '@example.com'), n FROM n;
INSERT INTO mail VALUES ('', 0), ('a', 0), ('Z', 0), ('/home', 0), ('Яна@example.com', 0);
CREATE TABLE bytes (k BINARY(8) NOT NULL PRIMARY KEY, v INT);
INSERT INTO bytes SELECT UNHEX(CONCAT(HEX(33 + n % 223), LPAD(HEX(CRC32(n)), 8, '3'), LPAD(n, 6, '4'))), n FROM n;
CREATE TABLE nulls (k VARCHAR(40) NULL UNIQUE KEY, v INT) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO nulls SELECT IF(n % 5, k, NULL), n FROM special JOIN n ON n.n = special.v;
CREATE TABLE ints (k INT NOT NULL PRIMARY KEY, v INT);
INSERT INTO ints SELECT n * 7 - 70000, n FROM n;
CREATE TABLE enums (e ENUM('b', 'a', '', 'c') NOT NULL, i INT NOT NULL, v INT, PRIMARY KEY (e, i)) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
INSERT INTO enums SELECT 1 + n % 4, n, n FROM n;
DROP TABLE n;
ANALYZE TABLE hex_ai, hex_bin, mixed_ai, mixed_cs, punct_l1, special, mail, bytes, nulls, ints, enums, comp, many;
SQL

declare -A src_count src_sum
for t in "${tables[@]}" "${planner_tables[@]}"; do
  src_count[$t]="$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${src_db}\`.\`${t}\`")"
  src_sum[$t]="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${src_db}\`.\`${t}\`" | cut -f2)"
done

failures=0
# run <name> <mydumper arguments...>
run() {
  local name="$1" t rows sum rc list
  shift
  list="$(printf ",${src_db}.%s" "${tables[@]}")"
  local dump="${workdir}/${name}"
  timeout 300 "${mydumper_bin}" "${conn_args[@]}" -T "${list#,}" -o "${dump}" --split-string-pk "$@" \
    >"${dump}.log" 2>&1
  rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    echo "FAIL: ${name}: mydumper exited with ${rc}:" >&2
    grep -m 3 CRITICAL "${dump}.log" >&2
    failures=$((failures + 1))
    return
  fi
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`;"
  if ! "${myloader_bin}" "${conn_args[@]}" -d "${dump}" -B "${dst_db}" -o --threads 4 >"${dump}.load.log" 2>&1; then
    echo "FAIL: ${name}: myloader failed:" >&2
    tail -3 "${dump}.load.log" >&2
    failures=$((failures + 1))
    return
  fi
  for t in "${tables[@]}"; do
    rows="$(awk -v section="[\`${src_db}\`.\`${t}\`]" '
      $0 == section { in_section = 1; next }
      /^\[/ { in_section = 0 }
      in_section && $1 == "rows" { print $3 }' "${dump}/metadata")"
    sum="$("${mysql_cmd[@]}" -e "CHECKSUM TABLE \`${dst_db}\`.\`${t}\`" | cut -f2)"
    if [[ "${rows}" != "${src_count[$t]}" || "${sum}" != "${src_sum[$t]}" ]]; then
      echo "FAIL: ${name}: ${t} has ${rows:-no} rows in the metadata of the dump, expected ${src_count[$t]}," \
           "and its restore $([[ "${sum}" == "${src_sum[$t]}" ]] && echo "has" || echo "does not have") the source checksum" >&2
      failures=$((failures + 1))
    fi
  done
  echo "${name}: done"
}

# check_many <name>: the chunks of the table many are numbered one by one
check_many() {
  local name="$1" files last
  [[ -f "${workdir}/${name}/metadata" ]] || return
  files="$(ls "${workdir}/${name}/${src_db}.many".[0-9]*.sql | wc -l)"
  last="$(ls "${workdir}/${name}/${src_db}.many".[0-9]*.sql | sed 's/.*\.\([0-9]*\)\.sql$/\1/' | sort -n | tail -1)"
  if [[ "${files}" -le 64 || "$((10#${last}))" -ne $((files - 1)) ]]; then
    echo "FAIL: ${name}: many has ${files} files, and the last number is ${last}" >&2
    failures=$((failures + 1))
  fi
  if [[ "$(awk -v section="[\`${src_db}\`.\`many\`]" '
      $0 == section { in_section = 1; next }
      /^\[/ { in_section = 0 }
      in_section && $1 == "data_files_order" { print $3 }' "${workdir}/${name}/metadata")" != "SEQUENTIAL" ]]; then
    echo "FAIL: ${name}: many is not SEQUENTIAL in the metadata" >&2
    failures=$((failures + 1))
  fi
}

run default
check_many default
run small-chunks --threads 16 --rows 500:1000:2000
run one-item --threads 8 --rows 100 --max-items-per-string-chunk 1
check_many one-item
run no-items-limit --threads 8 --max-items-per-string-chunk 0

tables+=("${planner_tables[@]}")
run planner --string-pk-planner=metadata
run planner-two-levels --threads 8 --string-pk-planner=metadata --string-pk-planner-max-probes 0

if [[ "${failures}" -ne 0 ]]; then
  echo "split string PK rows test: ${failures} failure(s)" >&2
  exit 1
fi
echo "split string PK rows test passed"
