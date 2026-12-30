#!/bin/bash
#
# Adapts a mydumper backup taken on one server so myloader can import it into
# a server of a different vendor and/or version.
#
#   test/adapt_backup_to_target.sh <source> <target> <backup_dir>
#
#   source/target: vendor:version, vendor is mysql, percona, mariadb, tidb
#                  or clickhouse (e.g. percona:5.7, mysql:9.7, mariadb:10.6,
#                  tidb:8.5, clickhouse:26.11)
#
# Only the backup is changed: SQL files (plain, .gz or .zst) and the metadata
# file. Data rows are never touched, only the SQL_MODE header of data files.
# Files of objects the target can not create are removed.
#
# Fixes applied:
#   - target MySQL/Percona >= 8.0: drop SQL modes removed in 8.0
#     (NO_AUTO_CREATE_USER, ...)
#   - MariaDB -> MySQL/Percona/TiDB: drop MariaDB only SQL modes and map the
#     UCA 14.0 collations
#   - MySQL/Percona/TiDB -> MariaDB: map
#     the MySQL 8 utf8mb4_0900_* collations to MariaDB ones and drop the
#     ONLY_FULL_GROUP_BY SQL mode
#   - into TiDB: spatial columns become LONGBLOB (SRID and SPATIAL KEY go),
#     triggers, routines and events are removed, and the checksums TiDB can
#     not reproduce (data: no CHECKSUM TABLE; spatial tables; FULLTEXT
#     indexes, which TiDB ignores) are removed
#   - from or into TiDB: database schema checksums are removed, the default
#     collations differ
#   - between vendors: view definitions are rewritten by each server, so
#     the view schema checksums can not match and are removed; CHECKSUM TABLE
#     differs on rows with NULLs, so data checksums of tables with nullable
#     columns are removed
#   - when database collations are changed, their schema checksum is removed
#   - from ClickHouse: the ClickHouse statements of the schema files become
#     MySQL ones (test/clickhouse_schema_to_mysql.py: MySQL types, the
#     ClickHouse key as a plain KEY), the view files are removed, as their
#     SQL is the one of ClickHouse, and so are all the checksums, which
#     ClickHouse can not compute
#   - from ClickHouse into ClickHouse: the same, but the tables keep their
#     ClickHouse definition, without the database in their name
#   - into ClickHouse: the CREATE TABLE statements become MergeTree tables
#     ordered by the primary key, with ClickHouse types, and CREATE DATABASE
#     gets an IF NOT EXISTS that ClickHouse runs
#     (test/mysql_schema_to_clickhouse.py). myloader restores the backup
#     through the MySQL protocol port of ClickHouse, with the
#     [myloader_clickhouse] section of mydumper.cnf, which skips the views,
#     triggers, routines, SET statements, transactions and checksums

set -o pipefail

usage()
{
  echo "Usage: $0 <source vendor:version> <target vendor:version> <backup_dir>" >&2
  exit 2
}

(( $# == 3 )) || usage
source_db=$1
target_db=$2
backup_dir=$3
[ -d "$backup_dir" ] || { echo "$0: backup directory '$backup_dir' not found" >&2; exit 2; }

# percona:5.7 -> vendor=percona family=mysql version=5007
parse_db()
{
  local db=$1 prefix=$2 vendor version major minor
  vendor=${db%%:*}
  version=${db#*:}
  [[ "$db" == *:* && "$version" =~ ^[0-9]+(\.[0-9]+)?$ ]] ||
    { echo "$0: '$db' must be vendor:version, e.g. mysql:8.0" >&2; exit 2; }
  major=${version%%.*}
  minor=0
  [[ "$version" == *.* ]] && minor=${version#*.}
  case $vendor in
    mysql|percona) printf -v "${prefix}_family" mysql ;;
    mariadb)       printf -v "${prefix}_family" mariadb ;;
    tidb)          printf -v "${prefix}_family" tidb ;;
    clickhouse)    printf -v "${prefix}_family" clickhouse ;;
    *) echo "$0: unknown vendor '$vendor' (mysql, percona, mariadb, tidb or clickhouse)" >&2; exit 2 ;;
  esac
  printf -v "${prefix}_vendor" %s "$vendor"
  printf -v "${prefix}_version" %s "$(( 10#$major * 1000 + 10#$minor ))"
}
parse_db "$source_db" source
parse_db "$target_db" target

echo "Adapting backup in $backup_dir from $source_db to $target_db"


sql_mode_remove=()       # SQL modes to remove from SET SQL_MODE / metadata
schema_sed=()            # sed expressions for schema files (*-schema*.sql)
drop_view_checksums=0
drop_database_schema_checksums=0
drop_nullable_data_checksums=0
from_clickhouse=0
from_clickhouse_options=()
to_clickhouse=0
drop_all_checksums=0
if [ "$source_family" = clickhouse ]
then
  from_clickhouse=1
  drop_all_checksums=1
  [ "$target_family" = clickhouse ] && from_clickhouse_options=(--to-clickhouse)
elif [ "$target_family" = clickhouse ]
then
  to_clickhouse=1
fi

if [ "$target_family" = mysql ] && (( target_version >= 8000 ))
then
  sql_mode_remove+=(NO_AUTO_CREATE_USER DB2 MAXDB MSSQL MYSQL323 MYSQL40 ORACLE
                    POSTGRESQL NO_FIELD_OPTIONS NO_KEY_OPTIONS NO_TABLE_OPTIONS)
fi

if [ "$source_family" = mariadb ] && [ "$target_family" != mariadb ]
then
  sql_mode_remove+=(SIMULTANEOUS_ASSIGNMENT EMPTY_STRING_IS_NULL TIME_ROUND_FRACTIONAL)
  # MariaDB >= 11.4 defaults to the UCA 14.0 collations, unknown in MySQL:
  # use the closest MySQL collation (accent/case sensitivity kept on 8.0+)
  if [ "$target_family" = tidb ]
  then
    # TiDB only has the utf8mb4 bin, general_ci, unicode_ci, 0900_ai_ci and
    # 0900_bin collations
    schema_sed+=(
      -e "s#utf8mb4_uca1400_\([a-z_]*\)\?as_cs#utf8mb4_0900_bin#g"
      -e "s#utf8mb4_uca1400_[a-z_]*#utf8mb4_0900_ai_ci#g"
      -e "s#utf8mb4_unicode_520_ci#utf8mb4_unicode_ci#g"
    )
  elif (( source_version >= 11004 ))
  then
    if (( target_version >= 8000 ))
    then
      schema_sed+=(
        -e "s#utf8mb4_uca1400_\([a-z_]*\)\?as_cs#utf8mb4_0900_as_cs#g"
        -e "s#utf8mb4_uca1400_\([a-z_]*\)\?as_ci#utf8mb4_0900_as_ci#g"
        -e "s#utf8mb4_uca1400_[a-z_]*#utf8mb4_0900_ai_ci#g"
      )
    else
      schema_sed+=(-e "s#utf8mb4_uca1400_[a-z_]*#utf8mb4_unicode_520_ci#g")
    fi
    # The database default collation changes
    drop_database_schema_checksums=1
  fi
fi

# TiDB writes MySQL 8 collations and accepts the same views as MySQL
if [ "$source_family" != mariadb ] && [ "$target_family" = mariadb ]
then
  schema_sed+=(
    # CREATE DATABASE ... /*!80016 DEFAULT ENCRYPTION='N' */
#    -e "s#[[:space:]]*/\*![0-9]* DEFAULT ENCRYPTION='[NnYy]' \*/##g"
    # CREATE TABLE ... ENCRYPTION='N' (MariaDB uses ENCRYPTED=YES/NO)
#    -e "s#[[:space:]]ENCRYPTION='[Nn]'##g"
#    -e "s#[[:space:]]ENCRYPTION='[Yy]'# ENCRYPTED=YES#g"
    # MySQL 8 collations, unknown before MariaDB 11.4
    -e "s#utf8mb4_0900_bin#utf8mb4_bin#g"
    -e "s#utf8mb4_[a-z0-9_]*0900_[a-z_]*#utf8mb4_unicode_520_ci#g"
  )
  drop_database_schema_checksums=1
  # MariaDB does not detect functional dependencies, so views valid in MySQL
  # fail with ERROR 1055 "isn't in GROUP BY" under ONLY_FULL_GROUP_BY
  sql_mode_remove+=(ONLY_FULL_GROUP_BY)
fi

spatial_types_bre='geometry\|point\|linestring\|polygon\|multipoint\|multilinestring\|multipolygon\|geometrycollection\|geomcollection'
drop_data_checksums=0
drop_object_types=()     # triggers routines events: files and checksums removed
spatial_tables=""        # db.table whose spatial columns became LONGBLOB
fulltext_tables=""       # db.table with FULLTEXT indexes, ignored by TiDB
to_tidb=0
if [ "$target_family" = tidb ] && [ "$source_family" != tidb ]
then
  to_tidb=1
  # TiDB has no spatial types: keep the WKB bytes in a LONGBLOB. Versioned
  # comments up to 8.0.11 are executed by TiDB, so SRID has to go too.
  # (GNU sed BRE, like every expression of the same sed call)
  schema_sed+=(
    -e "s#^\(  \`[^\`]*\` \)\(${spatial_types_bre}\)\( \|,\|\$\)#\1longblob\3#I"
    -e "s#[[:space:]]*/\*!80003 SRID [0-9]* \*/##g"
    # Spatial indexes go with the spatial types. mydumper writes the
    # constraints after the keys, so the line removed ends with a comma.
    -e "/^  SPATIAL KEY .*,\$/d"
  )
  # No triggers, stored routines or events in TiDB
  drop_object_types=(triggers routines events)
  # CHECKSUM TABLE is not supported by TiDB
  drop_data_checksums=1
fi

if [ "$source_family" != "$target_family" ] &&
   { [ "$source_family" = tidb ] || [ "$target_family" = tidb ]; }
then
  # TiDB defaults to utf8mb4_bin, MySQL and MariaDB to other collations: a
  # database created without one gets a different default on each side
  drop_database_schema_checksums=1
fi

if [ "$source_family" != "$target_family" ]
then
  drop_view_checksums=1
  # CHECKSUM TABLE gives different results on MySQL and MariaDB for rows that
  # contain NULL values, so tables with nullable columns can not be compared
  drop_nullable_data_checksums=1
fi

# sed expressions that drop the modes, applied only on SQL_MODE lines
sql_mode_sed=()
for mode in "${sql_mode_remove[@]}"
do
  sql_mode_sed+=(
    -e "/SQL_MODE[[:space:]]*=/I s/\([',]\)${mode},/\1/g"
    -e "/SQL_MODE[[:space:]]*=/I s/,${mode}'/'/g"
    -e "/SQL_MODE[[:space:]]*=/I s/'${mode}'/''/g"
  )
done

if (( ${#sql_mode_sed[@]} == 0 && ${#schema_sed[@]} == 0 && drop_view_checksums == 0 &&
      ${#drop_object_types[@]} == 0 && drop_data_checksums == 0 && from_clickhouse == 0 && to_clickhouse == 0 ))
then
  echo "Nothing to adapt"
  exit 0
fi

cat_file()
{
  case $1 in
    *.gz)  gzip -dc "$1" ;;
    *.zst) zstd -qdc "$1" ;;
    *)     cat "$1" ;;
  esac
}

# Runs sed with the given expressions on a plain, .gz or .zst file and
# rewrites it (keeping its compression) only when something changed
sed_file()
{
  local file=$1; shift
  filter_file "$file" sed "$@"
}

# The same with any filter command, reading the file on stdin
filter_file()
{
  local file=$1; shift
  local tmp="${file}.adapt.tmp"
  cat_file "$file" | "$@" > "$tmp" ||
    { echo "$0: failed to adapt $file" >&2; rm -f "$tmp"; return 1; }
  if cmp -s <(cat_file "$file") "$tmp"
  then
    rm -f "$tmp"
    return 0
  fi
  case $file in
    *.gz)  gzip -c "$tmp" > "$file" ;;
    *.zst) zstd -qc "$tmp" > "$file" ;;
    *)     cat "$tmp" > "$file" ;;
  esac || { echo "$0: failed to write $file" >&2; rm -f "$tmp"; return 1; }
  rm -f "$tmp"
  echo "  adapted $(basename "$file")"
}

errors=0
shopt -s nullglob

# Objects the target can not create: their files go (db-schema-routines.sql,
# db-schema-events.sql, db.table-schema-triggers.sql) and their checksums too
for type in "${drop_object_types[@]}"
do
  for file in "$backup_dir"/*-schema-${type}.sql "$backup_dir"/*-schema-${type}.sql.gz "$backup_dir"/*-schema-${type}.sql.zst
  do
    rm -f "$file" && echo "  removed $(basename "$file")" || errors=1
  done
done

# From ClickHouse: the views are in its SQL, and their checksums go with
# all the others; the other schema files get MySQL statements, or the
# ClickHouse ones that myloader can restore
if (( from_clickhouse ))
then
  for file in "$backup_dir"/*-schema-view.sql "$backup_dir"/*-schema-view.sql.gz "$backup_dir"/*-schema-view.sql.zst
  do
    rm -f "$file" && echo "  removed $(basename "$file")" || errors=1
  done
  translator="$(cd "$(dirname "$0")" && pwd)/clickhouse_schema_to_mysql.py"
  for file in "$backup_dir"/*-schema*.sql "$backup_dir"/*-schema*.sql.gz "$backup_dir"/*-schema*.sql.zst
  do
    filter_file "$file" python3 -I "$translator" "${from_clickhouse_options[@]}" || errors=1
  done
fi

# Into TiDB, found before the schema files are rewritten:
#   - tables with spatial columns: their structure no longer matches
#   - tables with FULLTEXT indexes: TiDB accepts and ignores them
if (( to_tidb ))
then
  for file in "$backup_dir"/*-schema.sql "$backup_dir"/*-schema.sql.gz "$backup_dir"/*-schema.sql.zst
  do
    name=$(basename "$file")
    name=${name%-schema.sql*}
    schema=$(cat_file "$file")
    if grep -qi "^  \`[^\`]*\` \(${spatial_types_bre}\)\( \|,\|\$\)" <<< "$schema"
    then
      spatial_tables+=" ${name}"
    fi
    if grep -q "^  FULLTEXT KEY " <<< "$schema"
    then
      fulltext_tables+=" ${name}"
    fi
  done
fi

for file in "$backup_dir"/*.sql "$backup_dir"/*.sql.gz "$backup_dir"/*.sql.zst
do
  expressions=("${sql_mode_sed[@]}")
  [[ "$(basename "$file")" == *-schema* ]] && expressions+=("${schema_sed[@]}")
  (( ${#expressions[@]} > 0 )) || continue
  sed_file "$file" "${expressions[@]}" || errors=1
done

# Into ClickHouse: the tables and databases get ClickHouse statements, after
# the expressions above
if (( to_clickhouse ))
then
  translator="$(cd "$(dirname "$0")" && pwd)/mysql_schema_to_clickhouse.py"
  for file in "$backup_dir"/*-schema.sql "$backup_dir"/*-schema.sql.gz "$backup_dir"/*-schema.sql.zst \
              "$backup_dir"/*-schema-create.sql "$backup_dir"/*-schema-create.sql.gz "$backup_dir"/*-schema-create.sql.zst
  do
    filter_file "$file" python3 -I "$translator" || errors=1
  done
fi

# Tables (db.table, as in the file names) with at least one nullable column:
# a column definition line of the CREATE TABLE without NOT NULL
nullable_tables=""
if (( drop_nullable_data_checksums ))
then
  for file in "$backup_dir"/*-schema.sql "$backup_dir"/*-schema.sql.gz "$backup_dir"/*-schema.sql.zst
  do
    if cat_file "$file" | grep -E '^  [`"]' | grep -qvi 'NOT NULL'
    then
      name=$(basename "$file")
      nullable_tables+=" ${name%-schema.sql*}"
    fi
  done
fi

metadata="$backup_dir/metadata"
if [ -f "$metadata" ]
then
  tmp="${metadata}.adapt.tmp"
  # Database sections are [`db`], table and view ones [`db`.`table`]
  sed -e '' "${sql_mode_sed[@]}" "$metadata" |
    awk -v drop_views=$drop_view_checksums -v drop_dbs=$drop_database_schema_checksums \
        -v nullable="$nullable_tables" -v spatial="$spatial_tables" -v fulltext="$fulltext_tables" \
        -v drop_data=$drop_data_checksums -v drop_objects="${drop_object_types[*]}" \
        -v drop_all=$drop_all_checksums '
      BEGIN {
        n = split(nullable, list, " "); for (i = 1; i <= n; i++) is_nullable[list[i]] = 1
        n = split(spatial, list, " "); for (i = 1; i <= n; i++) is_spatial[list[i]] = 1
        n = split(fulltext, list, " "); for (i = 1; i <= n; i++) is_fulltext[list[i]] = 1
        n = split(drop_objects, list, " "); for (i = 1; i <= n; i++) dropped_object[list[i] "_checksum"] = 1
      }
      drop_all && /^[a-z]+_checksum[[:space:]]*=/ { next }
      /^[a-z]+_checksum[[:space:]]*=/ {
        name = $0
        sub(/[[:space:]]*=.*/, "", name)
        if (name in dropped_object) next
        if (drop_data && name == "data_checksum") next
        if ((key in is_spatial) && (name == "schema_checksum" || name == "indexes_checksum")) next
        if ((key in is_fulltext) && name == "indexes_checksum") next
      }
      /^\[/ {
        section = $0
        quotes = gsub(/[`"]/, "&", section)
        is_database = (quotes == 2)
        is_view = 0
        key = section
        gsub(/^\[|\]$|[`"]/, "", key)
      }
      /^is_view[[:space:]]*=[[:space:]]*1/ { is_view = 1 }
      /^schema_checksum[[:space:]]*=/ {
        if ((drop_views && is_view) || (drop_dbs && is_database)) next
      }
      /^data_checksum[[:space:]]*=/ && (key in is_nullable) { next }
      { print }' > "$tmp" || { echo "$0: failed to adapt $metadata" >&2; errors=1; }
  if [ -f "$tmp" ] && ! cmp -s "$metadata" "$tmp"
  then
    mv "$tmp" "$metadata"
    echo "  adapted metadata"
  else
    rm -f "$tmp"
  fi
fi

exit $errors
