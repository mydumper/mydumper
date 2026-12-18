#!/bin/bash
#
# test/mysql_schema_to_clickhouse.py, used by adapt_backup_to_target.sh for a
# backup restored into ClickHouse: MySQL schema files, as mydumper writes
# them, become the expected ClickHouse statements. Needs no server.

set -uo pipefail
translator="$(cd "$(dirname "$0")" && pwd)/mysql_schema_to_clickhouse.py"
command -v python3 >/dev/null || { echo "Skipping: no python3" >&2; exit 0; }
failures=0

# check <label> <input> <expected>
check() {
  local result
  result=$(printf '%s' "$2" | python3 -I "${translator}")
  if [[ "${result}" == "$3" ]]; then
    echo "ok   $1"
  else
    failures=$((failures + 1))
    echo "FAIL $1 (expected < > result):"
    diff <(echo "$3") <(echo "${result}")
  fi
}

check "MySQL 8 table" '/*!40101 SET NAMES binary*/;
/*!40014 SET FOREIGN_KEY_CHECKS=0*/;
CREATE TABLE `t` (
  `id` int NOT NULL AUTO_INCREMENT,
  `u` bigint unsigned NOT NULL DEFAULT '"'"'0'"'"',
  `s` varchar(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL COMMENT '"'"'not null, really'"'"',
  `e` enum('"'"'a'"'"','"'"'b,c'"'"','"'"'NOT NULL'"'"') NOT NULL DEFAULT '"'"'a'"'"',
  `d` datetime(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  `g` int GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL,
  `we``ird` text,
  `n` decimal DEFAULT NULL,
  `y` year NOT NULL,
  `dt` date NOT NULL,
  `ts` timestamp NOT NULL,
  `f` float(7,4) NOT NULL,
  `j` json DEFAULT NULL,
  PRIMARY KEY (`id`,`u`),
  UNIQUE KEY `s` (`s`(10)),
  KEY `d` (`d`),
  CONSTRAINT `c` CHECK ((`id` > 0))
) ENGINE=InnoDB AUTO_INCREMENT=4 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
' '/*!40101 SET NAMES binary*/;
/*!40014 SET FOREIGN_KEY_CHECKS=0*/;
CREATE TABLE `t` (
  `id` Int32,
  `u` UInt64,
  `s` Nullable(String),
  `e` String,
  `d` Nullable(DateTime64(3)),
  `we``ird` Nullable(String),
  `n` Nullable(Decimal(10,0)),
  `y` UInt16,
  `dt` Date32,
  `ts` DateTime64(0),
  `f` Float32,
  `j` Nullable(String)
) ENGINE = MergeTree ORDER BY (`id`,`u`);'

check "no primary key, IF NOT EXISTS, MySQL 5.7 int(11)" 'CREATE TABLE IF NOT EXISTS `t2` (
  `a` int(11) DEFAULT NULL,
  `b` blob NOT NULL,
  `c` tinyint(3) unsigned zerofill NOT NULL
) ENGINE=MyISAM DEFAULT CHARSET=latin1;
' 'CREATE TABLE IF NOT EXISTS `t2` (
  `a` Nullable(Int32),
  `b` String,
  `c` UInt8
) ENGINE = MergeTree ORDER BY tuple();'

check "primary key with a prefix length" 'CREATE TABLE `t3` (
  `b` varchar(200) NOT NULL,
  PRIMARY KEY (`b`(20))
);
' 'CREATE TABLE `t3` (
  `b` String
) ENGINE = MergeTree ORDER BY (`b`);'

check "database" "/*!40101 SET NAMES binary*/;
CREATE DATABASE /*!32312 IF NOT EXISTS*/ \`db\` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /*!80016 DEFAULT ENCRYPTION='N' */;
" "/*!40101 SET NAMES binary*/;
CREATE DATABASE IF NOT EXISTS \`db\` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /*!80016 DEFAULT ENCRYPTION='N' */;"

check "not a CREATE TABLE" 'CREATE VIEW `v` AS SELECT 1;
' 'CREATE VIEW `v` AS SELECT 1;'

if (( failures )); then
  echo "${failures} case(s) failed" >&2
  exit 1
fi
echo "MySQL schema translated as expected"
