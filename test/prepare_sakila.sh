#!/bin/bash
#
# Writes the sakila sample database, ready to load, used by the migration
# tests (test_mydumper.sh, test/test_clickhouse_*.sh).
#
#   test/prepare_sakila.sh [--tidb] <output_dir> [database]
#
# <output_dir>/sakila-schema.sql and <output_dir>/sakila-data.sql are the
# files of sakila-db.tar.gz, with:
#   - every last_update TIMESTAMP column NOT NULL
#   - --tidb: address.location a LONGBLOB that keeps its WKB bytes, without
#     its SPATIAL KEY, as TiDB has no spatial types
#   - database: the database is named database instead of sakila
# The archive is sakila-db.tar.gz of the current directory, or of
# $SAKILA_ARCHIVE, downloaded there when it is missing.

set -o pipefail

tidb=0
if [ "$1" = --tidb ]
then
  tidb=1
  shift
fi
(( $# == 1 || $# == 2 )) || { echo "Usage: $0 [--tidb] <output_dir> [database]" >&2; exit 2; }
output_dir=$1
database=${2:-sakila}
[[ "${database}" =~ ^[A-Za-z0-9_]+$ ]] || { echo "$0: invalid database name: ${database}" >&2; exit 2; }
archive=${SAKILA_ARCHIVE:-sakila-db.tar.gz}

if [ ! -f "${archive}" ]
then
  wget -q -O "${archive}" https://midenok-forks.github.io/sakila-db.tar.gz ||
    curl -fsSL -o "${archive}" https://midenok-forks.github.io/sakila-db.tar.gz ||
    { rm -f "${archive}"; echo "$0: cannot download sakila-db.tar.gz" >&2; exit 1; }
fi

mkdir -p "${output_dir}" || exit 1
tar -xzf "${archive}" -C "${output_dir}" --strip-components=1 sakila-db/sakila-schema.sql sakila-db/sakila-data.sql || exit 1
schema="${output_dir}/sakila-schema.sql"
data="${output_dir}/sakila-data.sql"

sed -i 's/last_update TIMESTAMP/last_update TIMESTAMP NOT NULL/g;s/NOT NULL NOT NULL/NOT NULL/g' "${schema}" || exit 1

if (( tidb ))
then
  sed -i -e 's#/\*!50705 location GEOMETRY \*/ /\*!80003 SRID 0 \*/#/*!50705 location LONGBLOB */#' \
         -e '/SPATIAL KEY `idx_location`/d' "${schema}" || exit 1
fi

# The database name: DROP/CREATE SCHEMA, USE and the qualified names of the
# views; sakila followed by a letter (the e-mails of the data) stays
if [ "${database}" != sakila ]
then
  sed -i -E 's/\bsakila([.;])/'"${database}"'\1/g' "${schema}" "${data}" || exit 1
fi
