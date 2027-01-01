#!/bin/bash
#
# The rows are read from the server in the character set that the data files
# declare, whatever the thread did before and whatever the config file is:
#   - INSERT: the SET NAMES of the file;
#   - LOAD_DATA and CSV: the CHARACTER SET of the LOAD DATA statement.
# A thread that dumped the schema of a table and one that did not must write
# the same bytes, so every dump is taken with and without the schemas.
# The restored values are compared, as hex(), with the source.
#
# Usage: test/test_row_character_set.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# ROW_CHARACTER_SET_TEST_REQUIRE_DB and ROW_CHARACTER_SET_TEST_KEEP_WORKDIR.

test_name=row-character-set
env_prefix=ROW_CHARACTER_SET_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

src=row_character_set_src
dst=row_character_set_dst
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${src}; DROP DATABASE IF EXISTS ${dst}'"

if ! "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${src}; CREATE DATABASE ${src}; CREATE TABLE ${src}.g (v VARCHAR(20)) CHARSET=gbk; CREATE TABLE ${src}.u (v VARCHAR(20)) CHARSET=utf16" 2>"${workdir}/create.err"; then
  echo "Skipping ${test_name} test: no gbk or utf16 on the server ($(cat "${workdir}/create.err"))" >&2
  exit 0
fi

# Only hex literals: the client can use any character set.
# 0x815C is one gbk character whose second byte is a backslash.
schema="
  CREATE TABLE latin1_t (id INT PRIMARY KEY, v VARCHAR(20)) CHARSET=latin1;
  CREATE TABLE gbk_t (id INT PRIMARY KEY, v VARCHAR(20)) CHARSET=gbk;
  CREATE TABLE utf16_t (id INT PRIMARY KEY, v VARCHAR(20) CHARACTER SET utf16) CHARSET=utf8mb4;
  CREATE TABLE mixed_t (id INT PRIMARY KEY, v VARCHAR(20) CHARACTER SET latin1, u VARCHAR(20) CHARACTER SET utf8mb4, b VARBINARY(20)) CHARSET=utf8mb4;"
"${mysql_cmd[@]}" "${src}" <<SQL || exit 1
DROP TABLE g, u;
${schema}
INSERT INTO latin1_t VALUES (1, 0xE9), (2, 'plain'), (3, 0xF1616E64FA), (4, NULL);
INSERT INTO gbk_t VALUES (1, 0xD6D0CEC4), (2, 0x815C), (3, 'plain');
INSERT INTO utf16_t VALUES (1, 0x006100E9), (2, 0xD83DDE00), (3, 0x5C5C225C0A0A);
INSERT INTO mixed_t VALUES (1, 0xE9, 0xC3A9, 0xE9FF005C22), (2, NULL, 0xF09F9880, '');
SQL

rows() {
  "${mysql_cmd[@]}" "$1" -e "
    SELECT 'latin1', id, HEX(v) FROM latin1_t ORDER BY id;
    SELECT 'gbk', id, HEX(v) FROM gbk_t ORDER BY id;
    SELECT 'utf16', id, HEX(v) FROM utf16_t ORDER BY id;
    SELECT 'mixed', id, HEX(v), HEX(u), HEX(b) FROM mixed_t ORDER BY id" 2>&1
}
rows "${src}" >"${workdir}/source.txt"

# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
# by default
printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${workdir}/myloader.cnf"

# utf8mb4 as in the installed config file, from the section of the product,
# which is read when mydumper is already connected
product=mysql
version=$("${mysql_cmd[@]}" -e "SELECT CONCAT(VERSION(), ' ', @@version_comment)")
[[ "${version}" == *[Pp]ercona* ]] && product=percona
[[ "${version}" == *[Mm]aria* ]] && product=mariadb
cat >"${workdir}/product.cnf" <<CNF
[mydumper_${product}]
set-names=utf8mb4,utf8mb4
default-character-set=utf8mb4,utf8mb4
CNF
# The installed config file had this session variable
cat "${workdir}/product.cnf" - >"${workdir}/results_null.cnf" <<CNF
[mydumper_session_variables]
CHARACTER_SET_RESULTS = NULL
CNF

# run <label> <config file> <mydumper options...>
run() {
  local label=$1 cnf=$2; shift 2
  local schemas dir log
  for schemas in schemas no-schemas; do
    dir="${workdir}/${label}_${schemas}"
    log="${dir}.log"
    local options=("$@")
    "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}; CREATE DATABASE ${dst}"
    if [[ "${schemas}" == no-schemas ]]; then
      options+=(--no-schemas)
      "${mysql_cmd[@]}" "${dst}" -e "${schema}"
    fi
    # One thread: it dumps the schemas, if any, before the rows
    if ! "${mydumper_bin}" --defaults-file="${cnf}" "${conn_args[@]}" -v 3 -t 1 -B "${src}" -o "${dir}" \
        "${options[@]}" >"${log}" 2>&1; then
      fail "${label}, ${schemas}" "mydumper failed:"; show_log "${log}"; continue
    fi
    if ! "${myloader_bin}" --defaults-file="${workdir}/myloader.cnf" "${conn_args[@]}" -v 3 -t 2 -d "${dir}" -B "${dst}" >"${log}" 2>&1; then
      fail "${label}, ${schemas}" "myloader failed:"; show_log "${log}"; continue
    fi
    rows "${dst}" >"${dir}.txt"
    if diff "${workdir}/source.txt" "${dir}.txt" >"${dir}.diff"; then
      ok "${label}, ${schemas}" "the rows are the same"
    else
      fail "${label}, ${schemas}" "the rows changed (< source, > restored):"; sed 's/^/       /' "${dir}.diff"
    fi
  done
}

for format in INSERT LOAD_DATA CSV; do
  run "${format}" "${workdir}/empty.cnf" --format "${format}"
  run "${format} utf8mb4" "${workdir}/product.cnf" --format "${format}"
  run "${format} utf8mb4 CHARACTER_SET_RESULTS=NULL" "${workdir}/results_null.cnf" --format "${format}"
done
# Every value of these rows can be converted to utf8mb4, but the binary ones
# need --hex-blob to be loaded with that character set
run "LOAD_DATA converted" "${workdir}/empty.cnf" --format LOAD_DATA --load-data-character-set utf8mb4 --hex-blob

# The connection and the files can have different character sets
run "INSERT connection utf8mb4" "${workdir}/empty.cnf" --default-character-set auto,utf8mb4
run "INSERT files utf8mb4" "${workdir}/empty.cnf" --set-names binary,utf8mb4

# A filter with non-ASCII text matches a latin1 column, also when the rows are
# read as they are stored
{ cat "${workdir}/product.cnf"; printf "[\`%s\`.\`latin1_t\`]\nwhere = v = '\303\251'\n" "${src}"; } >"${workdir}/where.cnf"
for format in INSERT LOAD_DATA; do
  label="where_${format}"
  if ! "${mydumper_bin}" --defaults-file="${workdir}/where.cnf" "${conn_args[@]}" -v 3 -t 1 -T "${src}.latin1_t" \
      -o "${workdir}/${label}" --format "${format}" >"${workdir}/${label}.log" 2>&1; then
    fail "${label}" "mydumper failed:"; show_log "${workdir}/${label}.log"
  elif compgen -G "${workdir}/${label}/*.latin1_t.0*" >/dev/null; then  # no rows, no data file
    ok "${label}" "the row is in the dump"
  else
    fail "${label}" "the row is not in the dump"
  fi
done

# The text of the stored objects is written in the character set of the client
# that created them
if "${mysql_cmd[@]}" -e "CREATE PROCEDURE ${src}.probe() SELECT 1" 2>/dev/null; then
  for charset in latin1 utf8mb4; do
    e=$(printf '\303\251'); [[ "${charset}" == latin1 ]] && e=$(printf '\351')
    "${mysql_cmd[@]}" --default-character-set="${charset}" "${src}" <<SQL || exit 1
SET NAMES ${charset};
CREATE PROCEDURE p_${charset}() SELECT '${e}' AS x;
CREATE VIEW v_${charset} AS SELECT '${e}' AS x;
CREATE EVENT e_${charset} ON SCHEDULE EVERY 1 DAY DISABLE DO SELECT '${e}';
CREATE TRIGGER t_${charset} BEFORE INSERT ON latin1_t FOR EACH ROW SET @a = '${e}';
SQL
  done
  objects() {
    "${mysql_cmd[@]}" -e "
      SELECT ROUTINE_NAME, HEX(ROUTINE_DEFINITION) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '$1' ORDER BY 1;
      SELECT TABLE_NAME, HEX(VIEW_DEFINITION) FROM information_schema.VIEWS WHERE TABLE_SCHEMA = '$1' ORDER BY 1;
      SELECT EVENT_NAME, HEX(EVENT_DEFINITION) FROM information_schema.EVENTS WHERE EVENT_SCHEMA = '$1' ORDER BY 1;
      SELECT TRIGGER_NAME, HEX(ACTION_STATEMENT) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = '$1' ORDER BY 1" 2>/dev/null
  }
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${dst}"
  if ! "${mydumper_bin}" --defaults-file="${workdir}/product.cnf" "${conn_args[@]}" -v 3 -t 1 -B "${src}" -o "${workdir}/objects" \
      --triggers --routines --events >"${workdir}/objects.log" 2>&1 ||
     ! run_myloader "${workdir}/objects.log" -d "${workdir}/objects" -B "${dst}" --checksum=fail; then
    fail objects "failed:"; show_log "${workdir}/objects.log"
  elif [[ $(objects "${src}" | wc -l) -eq 9 ]] && diff <(objects "${src}") <(objects "${dst}") >"${workdir}/objects.diff"; then
    ok objects "the views, triggers, routines and events are the same"
  else
    fail objects "the objects changed (< source, > restored):"; sed 's/^/       /' "${workdir}/objects.diff"
  fi
fi

finish "the rows are read in the character set of the data files"
