#!/bin/bash
#
# The masquerade functions of a [`db`.`table`] section are applied in every
# --format. They were only set up for the formats that write INSERT statements,
# so LOAD_DATA and CSV wrote the clear text, without any message.
#
# Usage: test/test_masquerade_formats.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# MASQUERADE_TEST_REQUIRE_DB and MASQUERADE_TEST_KEEP_WORKDIR.

test_name=masquerade-formats
env_prefix=MASQUERADE_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=masquerade_formats_db
restored=masquerade_formats_restored_db
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}; DROP DATABASE IF EXISTS ${restored}'"

# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
myloader_cnf="${workdir}/myloader.cnf"
: >"${myloader_cnf}"
if [[ "$("${mysql_cmd[@]}" -e "SELECT @@GLOBAL.local_infile" 2>/dev/null)" == "0" ]]; then
  printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"
fi

# 2000 rows, dumped in several chunks by several threads. same has one value in
# all of them, and note and code are NULL in some rows
"${mysql_cmd[@]}" >/dev/null <<SQL || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS ${db};
CREATE DATABASE ${db};
CREATE TABLE ${db}.users (
  id INT NOT NULL PRIMARY KEY, email VARCHAR(100), phone INT, secret VARBINARY(50),
  same VARCHAR(50), note VARCHAR(50), code VARCHAR(50), gone VARCHAR(50),
  title VARCHAR(100), full_name VARCHAR(100), plain VARCHAR(50)) DEFAULT CHARSET=utf8mb4;
INSERT INTO ${db}.users
  SELECT id, CONCAT('alice', id, '@example.com'), 555000000 + id, CONCAT('secret', id), 'samevalue',
    IF(id % 5, 'cleartext', NULL), IF(id % 5, CONCAT('code-', id), NULL), 'cleartext',
    CONCAT('title', id), 'cleartext', CONCAT('plain "', id, '"')
  FROM (SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d AS id FROM
    (SELECT 0 d UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a,
    (SELECT 0 d UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) b,
    (SELECT 0 d UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) c,
    (SELECT 0 d UNION SELECT 1) e) ids;
ANALYZE TABLE ${db}.users;
SQL

section="[\`${db}\`.\`users\`]"
# apply and constant are SQL expressions, that the server computes on restore
cat >"${workdir}/rules.cnf" <<CNF
${section}
\`email\`=random_string
\`phone\`=random_int
\`secret\`=random_string
\`same\`=random_string WITH_MEM
\`note\`=random_format <string 6>-<number 3>
\`code\`=regex '[0-9]+' 'X'
\`gone\`=null
\`title\`=apply 'CONCAT(' ',"-applied")'
\`full_name\`=constant CONCAT(email,"-",id)
CNF
printf '%s\n`emial`=random_string\n' "${section}" >"${workdir}/unknown.cnf"

# Every clear text value of a masked column, also in hexadecimal: 'secret' is
# 736563726574. 'title' is not here: apply writes the value of the column. Nor is
# phone: a random number can be the one of another row, so only the restored rows
# are compared. The patterns are ones that the random functions can not write
clear_text='alice[0-9]|example\.com|secret[0-9]|736563726574|samevalue|cleartext|[^a-z]code-[0-9]'

# expect <label> <what> <condition>: the condition is true in all the rows
expect() {
  local bad
  bad=$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM ${restored}.users r JOIN ${db}.users o USING (id) WHERE NOT COALESCE($3, FALSE)")
  [[ "${bad}" == 0 ]] && ok "$1" "$2" || fail "$1" "$2: wrong in ${bad:-?} rows"
}

# check_dump <label> <config> [mydumper options...]: 0 when the dump is masked
check_dump() {
  local label=$1 cnf=$2 dump="${workdir}/$1" log="${workdir}/$1.log"
  shift 2
  if ! run_mydumper "${log}" --defaults-extra-file "${workdir}/${cnf}" -B "${db}" -o "${dump}" \
         --rows 100 --threads 4 "$@"; then
    fail "${label}" "mydumper failed:"; show_log "${log}"
    return 1
  fi
  if [[ $(find "${dump}" -name "${db}.users.*" ! -name '*-schema*' | wc -l) -lt 4 ]]; then
    fail "${label}" "the table is not dumped in chunks"
    return 1
  fi
  local found
  found=$(grep -rEohm1 "${clear_text}" "${dump}" --exclude='*-schema*' | sort | uniq | head -5 | tr '\n' ' ')
  if [[ -n "${found}" ]]; then
    fail "${label}" "clear text in the dump: ${found}"
    return 1
  fi
  ok "${label}" "no clear text in the dump"
}

check_restore() {
  local label=$1 log="${workdir}/$1.restore.log"
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS ${restored}"
  if ! run_myloader "${log}" --defaults-extra-file "${myloader_cnf}" -d "${workdir}/${label}" -s "${db}" -B "${restored}" --threads 4 ||
     grep -qE 'CRITICAL|ERROR' "${log}"; then
    fail "${label}" "myloader failed:"; show_log "${log}"
    return
  fi
  local rows
  rows=$("${mysql_cmd[@]}" -e "SELECT COUNT(*), COUNT(DISTINCT same) FROM ${restored}.users")
  [[ "${rows}" == $'2000\t1' ]] && ok "${label}" "all the rows, and one value WITH_MEM" ||
    fail "${label}" "rows and values of same: ${rows}, not 2000 1"
  expect "${label}" "random_string" "r.email REGEXP '^[a-z]+\$' AND LENGTH(r.email) = LENGTH(o.email)"
  expect "${label}" "random_int" "r.phone <> o.phone"
  expect "${label}" "random_string on a binary column" \
    "CONVERT(r.secret USING utf8mb4) REGEXP '^[a-z]+\$' AND LENGTH(r.secret) = LENGTH(o.secret)"
  expect "${label}" "random_format" "r.note REGEXP '^[a-z]{6}-[0-9]{3}\$'"
  expect "${label}" "regex" "r.code <=> IF(o.code IS NULL, NULL, 'code-X')"
  expect "${label}" "null" "r.gone IS NULL"
  expect "${label}" "apply" "r.title = CONCAT(o.title, '-applied')"
  expect "${label}" "constant" "r.full_name = CONCAT(r.email, '-', r.id)"
  expect "${label}" "a column without rule" "r.plain = o.plain"
}

for format in INSERT LOAD_DATA CSV; do
  check_dump "${format}" rules.cnf --format "${format}" && check_restore "${format}"
done
check_dump LOAD_DATA_hex rules.cnf --format LOAD_DATA --hex-blob && check_restore LOAD_DATA_hex
check_dump CSV_header rules.cnf --format CSV --include-header && check_restore CSV_header

# myloader runs the INSERT statements of the .dat files
check_dump CLICKHOUSE rules.cnf --format CLICKHOUSE --fields-enclosed-by "'" && check_restore CLICKHOUSE

# A rule for a column that is not in the dump is reported once per table, and
# with --strict-config nothing of the table is written
for format in INSERT LOAD_DATA CSV CLICKHOUSE; do
  log="${workdir}/unknown_${format}.log"
  message='of emial in section .* is not applied'
  run_mydumper "${log}" --defaults-extra-file "${workdir}/unknown.cnf" -B "${db}" -o "${workdir}/unknown_${format}" \
    --format "${format}" --rows 100 --threads 4
  status=$?
  count=$(grep -c "${message}" "${log}")
  [[ ${status} -eq 0 && ${count} -eq 1 ]] && ok "unknown_${format}" "reported once" ||
    fail "unknown_${format}" "exit ${status}, reported ${count} times"
  if run_mydumper "${log}" --defaults-extra-file "${workdir}/unknown.cnf" -B "${db}" -o "${workdir}/strict_${format}" \
       --format "${format}" --rows 100 --threads 4 --strict-config; then
    fail "strict_${format}" "mydumper exited with 0"
  elif ! grep -q "${message}" "${log}"; then
    fail "strict_${format}" "emial is not reported:"; show_log "${log}"
  elif grep -rq 'example\.com' "${workdir}/strict_${format}"; then
    fail "strict_${format}" "clear text in the dump"
  else
    ok "strict_${format}" "stops the dump"
  fi
done

finish "masquerade functions are applied in every format"
