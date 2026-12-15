#!/bin/bash
#
# mydumper --fields-escaped-by with an escape character other than '\'.
#
# The table holds a literal backslash ('Horse\Zebra') and a NULL. Each dump is
# restored with myloader and every column is compared, as hex(), with the
# source. With --format LOAD_DATA or CSV and --fields-escaped-by='|':
#   - a literal '\' must come back as '\', not as '|';
#   - a NULL must come back as NULL, not as the 2-character string '\N';
#   - a literal '|' must come back as '|'.
# The same dumps with the default escape character are run as a control.
#
# Usage: test/test_fields_escaped_by.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable,
# unless FIELDS_ESCAPED_BY_TEST_REQUIRE_DB=1. FIELDS_ESCAPED_BY_TEST_KEEP_WORKDIR=1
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
           --batch --skip-column-names)

src_db="fields_escaped_by_src"
dst_db="fields_escaped_by_dst"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

if ! "${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1; then
  echo "Skipping --fields-escaped-by test: cannot connect to ${mysql_host}:${mysql_port}" >&2
  [[ "${FIELDS_ESCAPED_BY_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
fi

workdir="$(mktemp -d "${TMPDIR:-/tmp}/fields-escaped-by.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${FIELDS_ESCAPED_BY_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# Row 1: literal backslash 'Horse\Zebra' (0x5C, not 0x1A). Row 2: NULL.
# Rows 3-8: the escape character '|' in the data, text that looks like an
# escape sequence ('|N', '\N'), the bytes LOAD DATA must escape, and ''.
# v is utf8mb4 and b is binary: with a utf8mb4 connection b is escaped by the
# fallback path of mydumper, so both escaping paths are run.
"${mysql_cmd[@]}" <<'SQL' || { echo "cannot create the source table" >&2; exit 1; }
DROP DATABASE IF EXISTS fields_escaped_by_src;
CREATE DATABASE fields_escaped_by_src;
CREATE TABLE fields_escaped_by_src.t (
  id INT NOT NULL PRIMARY KEY,
  v VARCHAR(100),
  b VARBINARY(100)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
INSERT INTO fields_escaped_by_src.t VALUES
  (1, 'Horse\\Zebra', 'Horse\\Zebra'),
  (2, NULL, NULL),
  (3, 'a|b||c|', 'a|b||c|'),
  (4, '|N', '|N'),
  (5, '\\N', '\\N'),
  (6, CONCAT('x', CHAR(0), 'y', CHAR(26), 'z\n\r\t"\',,'), CONCAT('x', CHAR(0), 'y', CHAR(26), 'z\n\r\t"\',,')),
  (7, CONCAT('\\|', CHAR(0), '|\\0|0\\Z|Z'), CONCAT('\\|', CHAR(0), '|\\0|0\\Z|Z')),
  (8, '', '');
SQL

query="SELECT id, IFNULL(HEX(v),'NULL'), IFNULL(HEX(b),'NULL') FROM t ORDER BY id"
expected=$("${mysql_cmd[@]}" "${src_db}" -e "${query}")

# LOAD DATA LOCAL needs local_infile on the server, which MySQL 8.0+ disables
# by default: myloader enables it, as in test_mydumper.sh.
myloader_cnf="${workdir}/myloader.cnf"
if "${mysql_cmd[@]}" -e "SELECT VERSION()" | grep -qi tidb; then
  : >"${myloader_cnf}"
else
  printf '[myloader_global_variables]\nlocal_infile=ON\n' >"${myloader_cnf}"
fi

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

# run <label> <mydumper options...>
run() {
  local label=$1; shift
  local dir="${workdir}/${label}"
  mkdir -p "${dir}"
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${dst_db}\`"

  if ! "${mydumper_bin}" "${conn_args[@]}" -B "${src_db}" -o "${dir}/dump" \
      --sync-thread-lock-mode NO_LOCK -t 2 -v 3 "$@" >"${dir}/mydumper.log" 2>&1; then
    fail "${label}" "mydumper failed:"
    grep -E 'CRITICAL|ERROR' "${dir}/mydumper.log" | tail -3 | sed 's/^/       /'
    return
  fi
  if ! "${myloader_bin}" --defaults-extra-file "${myloader_cnf}" "${conn_args[@]}" -d "${dir}/dump" \
      -B "${dst_db}" -t 2 -v 3 >"${dir}/myloader.log" 2>&1; then
    fail "${label}" "myloader failed:"
    grep -iE 'error|critical' "${dir}/myloader.log" | head -3 | sed 's/^/       /'
    return
  fi

  local actual
  actual=$("${mysql_cmd[@]}" "${dst_db}" -e "${query}")
  if [[ "${actual}" == "${expected}" ]]; then
    echo "ok   [${label}]"
    return
  fi
  local id v_src b_src v_dst b_dst what
  while IFS=$'\t' read -r id v_src b_src; do
    IFS=$'\t' read -r _ v_dst b_dst < <(awk -F'\t' -v id="${id}" '$1 == id' <<<"${actual}")
    case "${id}" in
      1) what="literal backslash (row 1)" ;;
      2) what="NULL (row 2)" ;;
      3) what="literal escape character (row 3)" ;;
      *) what="row ${id}" ;;
    esac
    [[ "${v_src}" == "${v_dst}" ]] || fail "${label}" "${what}: restored hex(v)=${v_dst}, expected ${v_src}"
    [[ "${b_src}" == "${b_dst}" ]] || fail "${label}" "${what}: restored hex(b)=${b_dst}, expected ${b_src}"
  done <<<"${expected}"
}

run load_data            --format LOAD_DATA
run csv                  --format CSV
run load_data_escaped_by --format LOAD_DATA --fields-escaped-by '|'
run csv_escaped_by       --format CSV --fields-escaped-by '|'
# With a utf8mb4 connection, binary columns are escaped by
# mysql_real_escape_string() instead of the fused single pass
run load_data_escaped_by_utf8 --format LOAD_DATA --fields-escaped-by '|' --default-character-set auto,utf8mb4
run csv_escaped_by_utf8       --format CSV --fields-escaped-by '|' --default-character-set auto,utf8mb4
run csv_utf8                  --format CSV --default-character-set auto,utf8mb4

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "--fields-escaped-by keeps literal backslashes, escape characters and NULLs"
