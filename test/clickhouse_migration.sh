# Sourced by the ClickHouse migration tests (test/test_clickhouse_*.sh).
#
# source_spec, adapt_to_clickhouse <backup directory> <ClickHouse version>
#   The source as adapt_backup_to_target.sh names it, and the backup adapted
#   by it into ClickHouse before myloader restores it.
#
# load_sakila <database>
#   Loads the sakila sample database (test/prepare_sakila.sh) into the source
#   server, as <database>. On TiDB its spatial column is a LONGBLOB, and its
#   triggers and routines, which TiDB does not have, are not created.
#   Uses ${mysql_cmd[@]}, ${workdir} and ${test_dir}; exits on failure.
#
# compare_database <label> <source database> <ClickHouse database>
#   Compares every table of the source database with the ClickHouse table of
#   the same name: the row count, and every value of every column but the
#   generated ones, as the hex of its text form ('N' for NULL), whatever the
#   order of the rows. Prints one "ok" or "FAIL" line per table and adds the
#   failed tables to $failures.
#
# The caller defines:
#   source_sql <database> <query>      runs the query on the source server
#   clickhouse_sql <database> <query>  runs the query on ClickHouse
# Both print the rows as tab separated values on stdout, nothing else.
#
# The values are compared as mydumper writes them: TIMESTAMP in UTC, as the
# dump sets TIME_ZONE='+00:00'; DECIMAL with its scale, as ClickHouse leaves
# out the trailing zeros; text, binary, spatial, ENUM, SET and JSON values
# as their bytes, kept by ClickHouse in String columns.

# Whether the source table has the same rows as the ClickHouse table
compare_table() {
  local label=$1 source_db=$2 clickhouse_db=$3 table=$4 dir=$5
  local source_list="" clickhouse_list="" column type scale
  while IFS=$'\t' read -r column type scale; do
    [[ -n "${source_list}" ]] && { source_list+=", "; clickhouse_list+=", "; }
    source_list+="IFNULL(HEX(CONCAT(\`${column}\`)), 'N')"
    case "${type}" in
      decimal|numeric)
        clickhouse_list+="ifNull(hex(toDecimalString(\`${column}\`, ${scale})), 'N')" ;;
      tinyint|smallint|mediumint|int|integer|bigint|year|date|datetime|timestamp)
        clickhouse_list+="ifNull(hex(toString(\`${column}\`)), 'N')" ;;
      *)
        clickhouse_list+="ifNull(hex(\`${column}\`), 'N')" ;;
    esac
  done < <(source_sql information_schema "SELECT COLUMN_NAME, LOWER(DATA_TYPE), IFNULL(NUMERIC_SCALE, 0)
      FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '${source_db}' AND TABLE_NAME = '${table}'
      AND EXTRA NOT LIKE '%GENERATED%' ORDER BY ORDINAL_POSITION")

  local source_file="${dir}/${source_db}.${table}.source.tsv"
  local clickhouse_file="${dir}/${source_db}.${table}.clickhouse.tsv"
  source_sql "${source_db}" "SET time_zone = '+00:00'; SELECT ${source_list} FROM \`${table}\`" 2> "${source_file}.err" |
    LC_ALL=C sort > "${source_file}"
  clickhouse_sql "${clickhouse_db}" "SELECT ${clickhouse_list} FROM \`${table}\`" 2> "${clickhouse_file}.err" |
    LC_ALL=C sort > "${clickhouse_file}"

  local source_rows clickhouse_rows
  source_rows=$(wc -l < "${source_file}")
  clickhouse_rows=$(wc -l < "${clickhouse_file}")
  if [[ -s "${clickhouse_file}.err" ]] && grep -q -i 'error\|exception' "${clickhouse_file}.err"; then
    failures=$((failures + 1))
    echo "FAIL [${label}] ${source_db}.${table}: ClickHouse can not read it:"
    grep -i -m2 'error\|exception' "${clickhouse_file}.err" | cut -c1-200 | sed 's/^/       /'
  elif [[ "${source_rows}" != "${clickhouse_rows}" ]]; then
    failures=$((failures + 1))
    echo "FAIL [${label}] ${source_db}.${table}: ${clickhouse_rows} rows in ClickHouse, ${source_rows} in the source"
  elif cmp -s "${source_file}" "${clickhouse_file}"; then
    echo "ok   [${label}] ${source_db}.${table}: ${clickhouse_rows} rows"
  else
    failures=$((failures + 1))
    echo "FAIL [${label}] ${source_db}.${table}: ClickHouse holds different values (hex, source < > ClickHouse):"
    diff "${source_file}" "${clickhouse_file}" | grep '^[<>]' | head -4 | cut -c1-200 | sed 's/^/       /'
  fi
}

compare_database() {
  local label=$1 source_db=$2 clickhouse_db=$3 dir="${workdir}/$1/compare" table
  mkdir -p "${dir}"
  local tables
  tables=$(source_sql information_schema "SELECT TABLE_NAME FROM information_schema.TABLES
      WHERE TABLE_SCHEMA = '${source_db}' AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME")
  if [[ -z "${tables}" ]]; then
    failures=$((failures + 1))
    echo "FAIL [${label}] ${source_db}: no table in the source"
    return
  fi
  for table in ${tables}; do
    compare_table "${label}" "${source_db}" "${clickhouse_db}" "${table}" "${dir}"
  done
}

# source_spec: the source server as adapt_backup_to_target.sh names it,
# vendor:major.minor (mysql:8.4, mariadb:11.4, tidb:8.5). Uses ${mysql_cmd[@]}.
source_spec() {
  local version
  version=$("${mysql_cmd[@]}" -e "SELECT VERSION()" 2>/dev/null)
  case "${version}" in
    *TiDB*)    echo "tidb:$(sed -nE 's/.*TiDB-v([0-9]+\.[0-9]+).*/\1/p' <<< "${version}")" ;;
    *MariaDB*) echo "mariadb:$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "${version}")" ;;
    *)         echo "mysql:$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "${version}")" ;;
  esac
}

# adapt_to_clickhouse <backup directory> <ClickHouse version>: the backup of
# the source server adapted for ClickHouse (test/adapt_backup_to_target.sh)
adapt_to_clickhouse() {
  local dir=$1 version
  version=$(sed -E 's/^([0-9]+)\.([0-9]+).*/\1.\2/' <<< "$2")
  bash "${test_dir}/adapt_backup_to_target.sh" "$(source_spec)" "clickhouse:${version}" "${dir}" > "${dir}.adapt.log" 2>&1 ||
    { echo "adapt_backup_to_target.sh failed:" >&2; cat "${dir}.adapt.log" >&2; return 1; }
}

load_sakila() {
  local database=$1 dir="${workdir}/sakila_source" options=()
  "${mysql_cmd[@]}" -e "SELECT VERSION()" 2>/dev/null | grep -qi tidb && options=(--tidb)
  bash "${test_dir}/prepare_sakila.sh" "${options[@]}" "${dir}" "${database}" ||
    { echo "cannot prepare sakila" >&2; exit 1; }
  # --force: TiDB rejects the triggers and routines
  "${mysql_cmd[@]}" --force < "${dir}/sakila-schema.sql" > "${dir}/load.log" 2>&1
  "${mysql_cmd[@]}" --force < "${dir}/sakila-data.sql" >> "${dir}/load.log" 2>&1
  [[ "$("${mysql_cmd[@]}" -e "SELECT COUNT(*) FROM \`${database}\`.payment" 2>/dev/null)" -gt 0 ]] ||
    { echo "cannot load sakila:" >&2; grep -m3 ERROR "${dir}/load.log" >&2; exit 1; }
}
