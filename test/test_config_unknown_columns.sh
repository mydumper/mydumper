#!/bin/bash
#
# A masking rule (columns_on_select_replace or a masquerade function) in the
# [`db`.`table`] section for a column that is not in the dump is reported: a
# warning, or an error with --strict-config. A mistyped name used to leave the
# real column in clear text without any message.
#
# Usage: test/test_config_unknown_columns.sh <mydumper> <myloader>
# See test/option_test_lib.sh for the connection; the environment variables are
# UNKNOWN_COLUMNS_TEST_REQUIRE_DB and UNKNOWN_COLUMNS_TEST_KEEP_WORKDIR.

test_name=config-unknown-columns
env_prefix=UNKNOWN_COLUMNS_TEST
source "$(dirname "${BASH_SOURCE[0]}")/option_test_lib.sh"

db=config_unknown_columns_db
on_exit "\"\${mysql_cmd[@]}\" -e 'DROP DATABASE IF EXISTS ${db}'"

"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS ${db};
CREATE DATABASE ${db};
CREATE TABLE ${db}.users (id INT NOT NULL PRIMARY KEY, email VARCHAR(100));
INSERT INTO ${db}.users VALUES (1,'alice@example.com'),(2,'bob@example.com');
SQL

# check <label> <section> <rule> <reported column or ''> [mydumper options...]
# Every rule runs without and with --strict-config
check() {
  local label=$1 section=$2 rule=$3 column=$4
  shift 4
  local cnf="${workdir}/${label}.cnf" strict log dump status message
  printf '[%s]\n%s\n' "${section}" "${rule}" >"${cnf}"
  message="of ${column} in section \\[.*\\] is not applied"
  for strict in "" --strict-config; do
    log="${workdir}/${label}${strict}.log"
    dump="${workdir}/${label}${strict}"
    run_mydumper "${log}" --defaults-extra-file "${cnf}" ${strict} -B "${db}" -o "${dump}" "$@"
    status=$?
    if [[ -z "${column}" ]]; then
      if [[ ${status} -ne 0 ]]; then
        fail "${label}${strict}" "mydumper exited with ${status}:"; show_log "${log}"
      elif grep -q "is not applied" "${log}"; then
        fail "${label}${strict}" "a column of the table is reported"
      else
        ok "${label}${strict}" "nothing is reported"
      fi
    elif ! grep -q -- "${message}" "${log}"; then
      fail "${label}${strict}" "${column} is not reported (exit ${status}):"; show_log "${log}"
    elif [[ -z "${strict}" && ${status} -ne 0 ]]; then
      fail "${label}" "mydumper exited with ${status}:"; show_log "${log}"
    elif [[ -n "${strict}" && ${status} -eq 0 ]]; then
      fail "${label}${strict}" "mydumper exited with 0"
    elif [[ -n "${strict}" ]] && grep -rq 'alice@example.com' "${dump}"; then
      fail "${label}${strict}" "the clear text is in the dump"
    else
      ok "${label}${strict}" "${column} is reported"
    fi
  done
}

own="\`${db}\`.\`users\`"
check replace "${own}" 'columns_on_select_replace_`email`=concat("user",id)' ''
check replace_unknown "${own}" 'columns_on_select_replace_`emial`=concat("user",id)' '`emial`'
check replace_case "${own}" 'columns_on_select_replace_`Email`=concat("user",id)' '`Email`'
check replace_list "${own}" 'columns_on_select_replace=`id`:id+1,`emial`:concat("user",id)' '`emial`'
check replace_no_data "${own}" 'columns_on_select_replace_`emial`=concat("user",id)' '`emial`' --no-data
check masquerade "${own}" '`email`=random_string' ''
check masquerade_unknown "${own}" '`emial`=random_string' 'emial'
# A section for any table can name a column that this table does not have
check any_table "\`${db}\`.\`\`" 'columns_on_select_replace_`phone`=1' ''
check any_database '``.`users`' 'columns_on_select_replace_`phone`=1' ''

finish "masking rules for unknown columns are reported"
