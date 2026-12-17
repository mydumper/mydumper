#!/bin/bash
#
# --all-tablespaces (#2461): the CREATE TABLESPACE statements that mydumper
# writes in all-schema-create-tablespace.sql recreate usable tablespaces.
#   - a tablespace with the default block size has no FILE_BLOCK_SIZE: it used
#     to get the filesystem block size, 4096, and then held no table of the
#     default 16K page size (ERROR 1478);
#   - a tablespace created with FILE_BLOCK_SIZE=8192 keeps it;
#   - an encrypted tablespace keeps ENCRYPTION='Y', when the server has a
#     keyring to create one.
# The tablespaces are dropped, the statements imported by hand, as myloader
# does not import that file, and myloader restores the tables into them.
#
# Usage: test/test_all_tablespaces_restore.sh <mydumper> <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). Skipped if the server is unreachable or
# has no InnoDB general tablespaces, unless TABLESPACES_TEST_REQUIRE_DB=1.
# TABLESPACES_TEST_KEEP_WORKDIR=1 keeps the dump and logs.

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

db=tablespaces_restore_db
ts=tablespaces_restore_ts
ts_zip=tablespaces_restore_ts_zip
ts_enc=tablespaces_restore_ts_enc
drop_all="DROP DATABASE IF EXISTS ${db}; DROP TABLESPACE ${ts}; DROP TABLESPACE ${ts_zip}; DROP TABLESPACE ${ts_enc};"

for f in "${mydumper_bin}" "${myloader_bin}"; do
  [[ -x "${f}" ]] || { echo "not executable: ${f}" >&2; exit 1; }
done

skip() {
  echo "Skipping --all-tablespaces restore test: $1" >&2
  [[ "${TABLESPACES_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}
"${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1 || skip "cannot connect to ${mysql_host}:${mysql_port}"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/tablespaces-restore.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -f -e "${drop_all}" >/dev/null 2>&1
  if [[ "${TABLESPACES_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT
# An empty defaults file: the compiled default config file changes nothing
: >"${workdir}/empty.cnf"

"${mysql_cmd[@]}" -f -e "${drop_all}" >/dev/null 2>&1
if ! "${mysql_cmd[@]}" -e "CREATE TABLESPACE ${ts} ADD DATAFILE '${ts}.ibd' ENGINE=InnoDB" 2>"${workdir}/create.err"; then
  skip "no general tablespaces on the server ($(cat "${workdir}/create.err"))"
fi
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source tables" >&2; exit 1; }
CREATE TABLESPACE ${ts_zip} ADD DATAFILE '${ts_zip}.ibd' FILE_BLOCK_SIZE = 8192 ENGINE=InnoDB;
CREATE DATABASE ${db};
CREATE TABLE ${db}.t (id INT PRIMARY KEY) TABLESPACE ${ts} ENGINE=InnoDB;
CREATE TABLE ${db}.t_zip (id INT PRIMARY KEY) TABLESPACE ${ts_zip} ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8 ENGINE=InnoDB;
INSERT INTO ${db}.t VALUES (1),(2);
INSERT INTO ${db}.t_zip VALUES (1),(2),(3);
SQL
# The encrypted tablespace needs a keyring
tables="t t_zip"
if "${mysql_cmd[@]}" -e "CREATE TABLESPACE ${ts_enc} ADD DATAFILE '${ts_enc}.ibd' ENCRYPTION = 'Y' ENGINE=InnoDB" 2>"${workdir}/enc.err"; then
  "${mysql_cmd[@]}" -e "CREATE TABLE ${db}.t_enc (id INT PRIMARY KEY) TABLESPACE ${ts_enc} ENCRYPTION = 'Y' ENGINE=InnoDB; INSERT INTO ${db}.t_enc VALUES (1);" ||
    { echo "cannot create the encrypted table" >&2; exit 1; }
  tables="t t_enc t_zip"
else
  echo "No encrypted tablespace, the server has no keyring: $(cat "${workdir}/enc.err")" >&2
fi

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }
ok() { echo "ok   [$1] $2"; }

dump="${workdir}/dump"
if ! "${mydumper_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -B "${db}" -o "${dump}" \
    --all-tablespaces -v 3 >"${workdir}/mydumper.log" 2>&1; then
  fail dump "mydumper --all-tablespaces failed:"
  grep -E 'CRITICAL|ERROR' "${workdir}/mydumper.log" | head -3 | sed 's/^/       /'
  exit 1
fi
tablespace_file="${dump}/all-schema-create-tablespace.sql"
[[ -f "${tablespace_file}" ]] || { fail dump "no all-schema-create-tablespace.sql"; exit 1; }

# statement <tablespace>: its CREATE TABLESPACE in the file; the server may have others
statement() { grep -E "^CREATE TABLESPACE .$1. " "${tablespace_file}"; }

s=$(statement "${ts}")
if [[ -n "${s}" && "${s}" != *FILE_BLOCK_SIZE* && "${s}" != *ENCRYPTION* ]]; then
  ok default "${s}"
else
  fail default "expected no FILE_BLOCK_SIZE nor ENCRYPTION: ${s:-no statement}"
fi
s=$(statement "${ts_zip}")
if [[ "${s}" == *"FILE_BLOCK_SIZE = 8192"* && "${s}" != *ENCRYPTION* ]]; then
  ok compressed "${s}"
else
  fail compressed "expected FILE_BLOCK_SIZE = 8192: ${s:-no statement}"
fi
if [[ "${tables}" == *t_enc* ]]; then
  s=$(statement "${ts_enc}")
  if [[ "${s}" == *"ENCRYPTION = 'Y'"* && "${s}" != *FILE_BLOCK_SIZE* ]]; then
    ok encrypted "${s}"
  else
    fail encrypted "expected ENCRYPTION = 'Y': ${s:-no statement}"
  fi
fi

# Import the statements of the test by hand and restore the tables into them
"${mysql_cmd[@]}" -f -e "${drop_all}" >/dev/null 2>&1
grep -E "^CREATE TABLESPACE .(${ts}|${ts_zip}|${ts_enc})." "${tablespace_file}" >"${workdir}/tablespaces.sql"
if ! "${mysql_cmd[@]}" <"${workdir}/tablespaces.sql" 2>"${workdir}/import.err"; then
  fail import "the CREATE TABLESPACE statements failed: $(cat "${workdir}/import.err")"
fi
if "${myloader_bin}" --defaults-file="${workdir}/empty.cnf" "${conn_args[@]}" -d "${dump}" -v 3 \
    >"${workdir}/myloader.log" 2>&1; then
  placed=""
  for t in ${tables}; do
    p=$("${mysql_cmd[@]}" -e "SELECT CONCAT(s.NAME, ':', COUNT(*)) FROM ${db}.${t}
          JOIN information_schema.INNODB_TABLES i ON i.NAME = '${db}/${t}'
          JOIN information_schema.INNODB_TABLESPACES s ON s.SPACE = i.SPACE GROUP BY s.NAME" 2>/dev/null ||
        "${mysql_cmd[@]}" -e "SELECT CONCAT(s.NAME, ':', COUNT(*)) FROM ${db}.${t}
          JOIN information_schema.INNODB_SYS_TABLES i ON i.NAME = '${db}/${t}'
          JOIN information_schema.INNODB_SYS_TABLESPACES s ON s.SPACE = i.SPACE GROUP BY s.NAME")
    placed+="${placed:+ }${t}@${p}"
  done
  expected="t@${ts}:2 t_zip@${ts_zip}:3"
  [[ "${tables}" == *t_enc* ]] && expected="t@${ts}:2 t_enc@${ts_enc}:1 t_zip@${ts_zip}:3"
  if [[ "${placed}" == "${expected}" ]]; then
    ok restore "the tables and their rows are restored into their tablespaces"
  else
    fail restore "restored table@tablespace:rows: ${placed}, expected ${expected}"
  fi
else
  fail restore "myloader failed to restore the tables into the tablespaces:"
  grep -E 'CRITICAL|ERROR' "${workdir}/myloader.log" | head -3 | sed 's/^/       /'
  sed 's/^/       /' "${workdir}/tablespaces.sql"
fi

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "--all-tablespaces recreates usable tablespaces"
