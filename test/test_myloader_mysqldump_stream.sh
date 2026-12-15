#!/bin/bash
#
# myloader --mysqldump --stream restores a dump taken by mysqldump with its
# default options (issues #1859, #1291): DROP TABLE IF EXISTS, LOCK TABLES,
# CREATE DATABASE / USE, the session settings saved in @OLD_ variables at the
# top and restored at the end, the GTID state, triggers and views.
#
# The dump is piped from mysqldump into myloader, then every table is compared
# with CHECKSUM TABLE, and the views, triggers, routines and events are
# compared with information_schema:
#   - mysqldump --databases, restored to another name with -B src:dst, and
#     without -B, with its CREATE DATABASE
#   - mysqldump <db> (no CREATE DATABASE / USE), restored with -B dst
#   - the same dump again into the restored database: fails without
#     --drop-table (ERROR 1050), succeeds with it
#   - a dump that starts with the MariaDB sandbox line
#   - the options documented before: --no-create-db --add-drop-table=false
#     --add-locks=false
#   - dumps without comments nor header: --compact, --skip-comments, and
#     --skip-quote-names, --skip-opt (an INSERT per row, no LOCK TABLES),
#     --no-autocommit --insert-ignore --complete-insert --add-drop-database
#   - the schema and the data in two dumps: --no-data, then --no-create-info
#   - mysqlpump, which qualifies every name with its database, writes the
#     placeholders of the views without /*!50001 and adds the secondary
#     indexes after the data (skipped without mysqlpump)
#
# The server can be MySQL or MariaDB, with $MYSQLDUMP set to mariadb-dump.
#
# Usage: test/test_myloader_mysqldump_stream.sh <myloader>
# Connection: $MYSQL_HOST, $MYSQL_TCP_PORT, $MYSQL_USER, $MYSQL_PASSWORD
# (127.0.0.1:3306, root, no password). $MYSQLDUMP is the mysqldump binary
# (mysqldump from PATH). Skipped if the server is unreachable or there is no
# mysqldump, unless MYSQLDUMP_STREAM_TEST_REQUIRE_DB=1.
# MYSQLDUMP_STREAM_TEST_KEEP_WORKDIR=1 keeps the dumps and logs.

set -uo pipefail

myloader_bin="${1:-./myloader}"
mysqldump_bin="${MYSQLDUMP:-mysqldump}"

mysql_host="${MYSQL_HOST:-127.0.0.1}"
mysql_port="${MYSQL_TCP_PORT:-3306}"
mysql_user="${MYSQL_USER:-root}"
mysql_password="${MYSQL_PASSWORD:-}"

conn_args=(--host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
if [[ -n "${mysql_password}" ]]; then
  conn_args+=(--password "${mysql_password}")
  export MYSQL_PWD="${mysql_password}"
fi
client_args=(--protocol=tcp --host "${mysql_host}" --port "${mysql_port}" --user "${mysql_user}")
mysql_cmd=(mysql "${client_args[@]}" --batch --skip-column-names)

src_db="myloader_mysqldump_src"
dst_db="myloader_mysqldump_dst"

[[ -x "${myloader_bin}" ]] || { echo "not executable: ${myloader_bin}" >&2; exit 1; }

skip() {
  echo "Skipping myloader --mysqldump test: $1" >&2
  [[ "${MYSQLDUMP_STREAM_TEST_REQUIRE_DB:-0}" == "1" ]] && exit 1
  exit 0
}
command -v "${mysqldump_bin}" >/dev/null 2>&1 || skip "no ${mysqldump_bin}"
"${mysql_cmd[@]}" -e "SELECT 1" >/dev/null 2>&1 || skip "cannot connect to ${mysql_host}:${mysql_port}"

workdir="$(mktemp -d "${TMPDIR:-/tmp}/myloader-mysqldump.XXXXXX")"
cleanup() {
  "${mysql_cmd[@]}" -e "DROP DATABASE IF EXISTS \`${src_db}\`; DROP DATABASE IF EXISTS \`${dst_db}\`;" >/dev/null 2>&1
  if [[ "${MYSQLDUMP_STREAM_TEST_KEEP_WORKDIR:-0}" == "1" ]]; then
    echo "Keeping workdir: ${workdir}" >&2
  else
    rm -rf "${workdir}"
  fi
}
trap cleanup EXIT

# The rows are inserted in a time zone other than UTC: mysqldump writes the
# TIMESTAMP values in UTC, after its SET TIME_ZONE='+00:00'. The trigger on
# trg_t writes to log: it must not run again while the rows are restored.
"${mysql_cmd[@]}" <<SQL || { echo "cannot create the source database" >&2; exit 1; }
DROP DATABASE IF EXISTS \`${src_db}\`;
CREATE DATABASE \`${src_db}\` DEFAULT CHARACTER SET latin1;
USE \`${src_db}\`;
SET time_zone = '+05:00';
CREATE TABLE parent (id INT PRIMARY KEY, v VARCHAR(50), ts TIMESTAMP NULL) DEFAULT CHARSET=utf8mb4;
INSERT INTO parent VALUES (1, 'a', '2020-01-01 00:00:00'), (2, 'b;c', NULL), (3, 'x\ny', '2024-06-30 23:59:59'), (4, 'ñandú €', NOW());
CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, FOREIGN KEY (parent_id) REFERENCES parent (id));
INSERT INTO child VALUES (1, 4), (2, 1);
CREATE TABLE \`odd.name\` (id INT PRIMARY KEY, c TEXT);
INSERT INTO \`odd.name\` VALUES (1, 'line1\n\nline3');
CREATE TABLE empty_t (id INT PRIMARY KEY);
CREATE TABLE log (id INT AUTO_INCREMENT PRIMARY KEY, msg VARCHAR(100));
CREATE TABLE trg_t (id INT PRIMARY KEY, v VARCHAR(10));
CREATE TRIGGER trg_bi BEFORE INSERT ON trg_t FOR EACH ROW SET NEW.v = UPPER(NEW.v);
DELIMITER //
CREATE TRIGGER trg_ai AFTER INSERT ON trg_t FOR EACH ROW
BEGIN

  INSERT INTO log (msg) VALUES (CONCAT('ins ', NEW.id));
END//
CREATE PROCEDURE p1()
BEGIN
  -- a comment

  SELECT 1;
END//
DELIMITER ;
CREATE FUNCTION f1(x INT) RETURNS INT DETERMINISTIC RETURN x * 2;
INSERT INTO trg_t VALUES (1, 'abc'), (2, 'def');
CREATE VIEW vb AS SELECT id, v FROM trg_t;
CREATE VIEW va AS SELECT id FROM vb;
CREATE EVENT ev1 ON SCHEDULE EVERY 1 DAY DISABLE DO DELETE FROM log WHERE id < 0;
SQL

failures=0
fail() { failures=$((failures + 1)); echo "FAIL [$1] $2"; }

# dump <file> [mysqldump options...]
dump() {
  local file=$1; shift
  if ! "${mysqldump_bin}" "${client_args[@]}" "$@" >"${file}" 2>"${file}.err"; then
    echo "mysqldump failed:" >&2
    cat "${file}.err" >&2
    exit 1
  fi
}

# load <label> <dump file> [myloader options...]: pipes the dump into myloader
load() {
  local label=$1 file=$2; shift 2
  # In a subshell, so bash does not report a myloader that aborts. myloader
  # 1.1.0 waited forever for the metadata of a mysqldump stream.
  (cat "${file}" | timeout 120 "${myloader_bin}" "${conn_args[@]}" --mysqldump --stream -t 4 -v 3 "$@" \
    >"${workdir}/${label}.log" 2>&1) 2>/dev/null
}

query() {
  "${mysql_cmd[@]}" -e "$1"
}

# compare <label> [charset]: the restored database must be the source
# database. Its character set is compared only with charset: with -B, myloader
# creates the target database before the stream brings the CREATE DATABASE.
# The triggers are not compared with skip_triggers=1. The views are compared
# without the database that qualifies their columns and tables: MariaDB
# qualifies the columns of a view created over the placeholder of another.
compare() {
  local label=$1 check_charset=${2:-} failures_before=${failures} t a b
  for t in $(query "SELECT table_name FROM information_schema.tables WHERE table_schema = '${src_db}' AND table_type = 'BASE TABLE' ORDER BY 1"); do
    a=$(query "CHECKSUM TABLE \`${src_db}\`.\`${t}\`" | cut -f2)
    b=$(query "CHECKSUM TABLE \`${dst_db}\`.\`${t}\`" 2>&1 | cut -f2)
    [[ "${a}" == "${b}" ]] || fail "${label}" "table ${t}: checksum ${b}, expected ${a}"
  done
  local what whats=("table_name, table_type, engine, table_collation FROM information_schema.tables WHERE table_schema")
  [[ -n "${skip_triggers:-}" ]] ||
    whats+=("trigger_name, event_object_table, action_timing, action_statement FROM information_schema.triggers WHERE trigger_schema")
  whats+=("routine_name, routine_type, routine_definition FROM information_schema.routines WHERE routine_schema"
    "event_name, event_definition, status FROM information_schema.events WHERE event_schema"
    "table_name, REPLACE(REPLACE(view_definition, '\`${dst_db}\`.', ''), '\`${src_db}\`.', '') FROM information_schema.views WHERE table_schema")
  [[ -z "${check_charset}" ]] ||
    whats+=("default_character_set_name FROM information_schema.schemata WHERE schema_name")
  for what in "${whats[@]}"; do
    if ! diff <(query "SELECT ${what} = '${src_db}' ORDER BY 1") <(query "SELECT ${what} = '${dst_db}' ORDER BY 1") >"${workdir}/${label}.diff"; then
      fail "${label}" "differs: SELECT ${what%% FROM*}"
      sed 's/^/       /' "${workdir}/${label}.diff" | head -6
    fi
  done
  [[ ${failures} -eq ${failures_before} ]]
}

# run <label> <dump file> [myloader options...]: restores the dump into an
# empty database and compares it with the source
run() {
  local label=$1 file=$2 charset=""; shift 2
  query "DROP DATABASE IF EXISTS \`${dst_db}\`"
  # myloader creates the database of -B itself, before the stream brings its
  # CREATE DATABASE: it is created as the source, for the tables without
  # character set (mariadb-dump --skip-create-options)
  if [[ " $* " == *" -B "* ]]; then
    query "CREATE DATABASE \`${dst_db}\` DEFAULT CHARACTER SET latin1"
  else
    charset=charset
  fi
  if ! load "${label}" "${file}" "$@"; then
    fail "${label}" "myloader failed:"
    grep -iE 'error|critical' "${workdir}/${label}.log" | head -3 | sed 's/^/       /'
    return
  fi
  compare "${label}" ${charset} && echo "ok   [${label}]"
}

# Default options, plus the routines and the events
dump "${workdir}/databases.sql" --routines --events --databases "${src_db}"
dump "${workdir}/one_database.sql" --routines --events "${src_db}"
dump "${workdir}/old_options.sql" --routines --events --no-create-db --add-drop-table=false \
  --add-locks=false --databases "${src_db}"
dump "${workdir}/compact.sql" --compact --routines --events --databases "${src_db}"
dump "${workdir}/compact_one.sql" --compact --routines --events "${src_db}"
dump "${workdir}/skip_comments.sql" --skip-comments --routines --events --databases "${src_db}"
dump "${workdir}/skip_quote_names.sql" --skip-quote-names --routines --events --databases "${src_db}"
# --create-options: mariadb-dump --skip-opt leaves out the character set of the tables
dump "${workdir}/skip_opt.sql" --skip-opt --create-options --routines --events --databases "${src_db}"
dump "${workdir}/insert_options.sql" --no-autocommit --insert-ignore --complete-insert --add-drop-database \
  --routines --events --databases "${src_db}"
dump "${workdir}/no_data.sql" --no-data --skip-triggers --routines --events "${src_db}"
dump "${workdir}/no_create_info.sql" --no-create-info --skip-triggers "${src_db}"
{ printf '/*M!999999\\- enable the sandbox mode */ \n\n'; cat "${workdir}/databases.sql"; } >"${workdir}/sandbox.sql"
# The same dump, of a database already named as the target
sed "s/\`${src_db}\`/\`${dst_db}\`/g; s/'${src_db}'/'${dst_db}'/g" "${workdir}/databases.sql" >"${workdir}/renamed.sql"

grep -q "^DROP TABLE IF EXISTS" "${workdir}/databases.sql" &&
  grep -q "^LOCK TABLES" "${workdir}/databases.sql" &&
  grep -q "^CREATE DATABASE" "${workdir}/databases.sql" &&
  grep -q "SET TIME_ZONE=@OLD_TIME_ZONE" "${workdir}/databases.sql" ||
  fail "mysqldump" "the default dump lacks DROP TABLE, LOCK TABLES, CREATE DATABASE or the restore of TIME_ZONE"

run databases "${workdir}/databases.sql" -B "${src_db}:${dst_db}"
run without_B "${workdir}/renamed.sql"
run one_database "${workdir}/one_database.sql" -B "${dst_db}"

# The tables are already there: like the restore of a mydumper backup, it
# needs --drop-table
if load again "${workdir}/one_database.sql" -B "${dst_db}"; then
  fail "again" "restoring into existing tables without --drop-table did not fail"
elif ! grep -q "1050" "${workdir}/again.log"; then
  fail "again" "restoring into existing tables without --drop-table did not fail with ERROR 1050:"
  grep -iE 'error|critical' "${workdir}/again.log" | head -3 | sed 's/^/       /'
else
  echo "ok   [again] ERROR 1050 without --drop-table"
fi
if ! load again_drop "${workdir}/one_database.sql" -B "${dst_db}" --drop-table; then
  fail "again_drop" "myloader --drop-table failed:"
  grep -iE 'error|critical' "${workdir}/again_drop.log" | head -3 | sed 's/^/       /'
else
  compare again_drop && echo "ok   [again_drop]"
fi

run sandbox "${workdir}/sandbox.sql" -B "${src_db}:${dst_db}"
query "DROP DATABASE IF EXISTS \`${dst_db}\`; CREATE DATABASE \`${dst_db}\` DEFAULT CHARACTER SET latin1"
if ! load old_options "${workdir}/old_options.sql" -B "${dst_db}"; then
  fail "old_options" "myloader failed:"
  grep -iE 'error|critical' "${workdir}/old_options.log" | head -3 | sed 's/^/       /'
else
  compare old_options && echo "ok   [old_options]"
fi

run compact "${workdir}/compact.sql" -B "${src_db}:${dst_db}"
run compact_one "${workdir}/compact_one.sql" -B "${dst_db}"
run skip_comments "${workdir}/skip_comments.sql" -B "${src_db}:${dst_db}"
run skip_quote_names "${workdir}/skip_quote_names.sql" -B "${src_db}:${dst_db}"
run skip_opt "${workdir}/skip_opt.sql" -B "${src_db}:${dst_db}"
run insert_options "${workdir}/insert_options.sql" -B "${src_db}:${dst_db}"

# The data restored into the tables created by a dump without data
query "DROP DATABASE IF EXISTS \`${dst_db}\`"
if ! load no_data "${workdir}/no_data.sql" -B "${dst_db}"; then
  fail "no_data" "myloader failed:"
  grep -iE 'error|critical' "${workdir}/no_data.log" | head -3 | sed 's/^/       /'
elif ! load no_create_info "${workdir}/no_create_info.sql" -B "${dst_db}"; then
  fail "no_create_info" "myloader failed:"
  grep -iE 'error|critical' "${workdir}/no_create_info.log" | head -3 | sed 's/^/       /'
else
  # without triggers: the data would fire them again
  skip_triggers=1 compare no_create_info && echo "ok   [no_data + no_create_info]"
fi

if command -v mysqlpump >/dev/null 2>&1 &&
    mysqlpump "${client_args[@]}" --set-gtid-purged=OFF --routines --events --databases "${src_db}" \
      >"${workdir}/mysqlpump.sql" 2>"${workdir}/mysqlpump.sql.err"; then
  run mysqlpump "${workdir}/mysqlpump.sql" -B "${src_db}:${dst_db}"
else
  echo "skip [mysqlpump] no mysqlpump, or it cannot dump this server"
fi

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "myloader --mysqldump --stream restores the dumps of mysqldump and mysqlpump, whatever their options"
