#!/bin/bash
#
# test/clickhouse_schema_to_mysql.py, used by adapt_backup_to_target.sh for a
# backup taken from ClickHouse: the SHOW CREATE statements of ClickHouse
# 26.11 for a table with every kind of column, a database and a view become
# the expected MySQL statements. Needs no server.

set -uo pipefail
translator="$(cd "$(dirname "$0")" && pwd)/clickhouse_schema_to_mysql.py"
command -v python3 >/dev/null || { echo "Skipping: no python3" >&2; exit 0; }

expected=$(cat <<'EOF'
/*!40101 SET NAMES binary*/;
CREATE DATABASE IF NOT EXISTS `adapt_probe`;
CREATE TABLE `t` (
  `id` int unsigned NOT NULL,
  `i8` tinyint NOT NULL,
  `u64` bigint unsigned NULL,
  `f` float NOT NULL,
  `d` double NOT NULL,
  `dec` decimal(10,2) NOT NULL,
  `dt` date NOT NULL,
  `dt32` date NULL,
  `ts` datetime NOT NULL,
  `ts_tz` datetime NOT NULL,
  `ts64` datetime(3) NOT NULL,
  `s` longblob NOT NULL,
  `fs` binary(4) NOT NULL,
  `lc` longblob NOT NULL,
  `lcn` longblob NULL,
  `e` enum('red','it\'s') NOT NULL,
  `b` tinyint(1) NOT NULL,
  `u` char(36) NOT NULL,
  `ip4` varchar(15) NOT NULL,
  `ip6` varchar(39) NOT NULL,
  `arr` longtext NOT NULL,
  `m` longtext NOT NULL,
  `tup` longtext NOT NULL,
  `j` longtext NOT NULL,
  `def` longblob NOT NULL,
  `cod` int unsigned NOT NULL,
  KEY `clickhouse_key` (`id`)
);
CREATE TABLE `no key` (
  `a` decimal(38,4) NULL,
  `s` longblob NOT NULL,
  KEY `clickhouse_key` (`s`(255))
);
CREATE TABLE `by_function` (
  `ts` datetime NOT NULL
);
EOF
)

result=$(python3 -I "${translator}" <<'EOF'
/*!40101 SET NAMES binary*/;
CREATE DATABASE adapt_probe
ENGINE = Atomic
;
CREATE TABLE adapt_probe.t
(
    `id` UInt32,
    `i8` Int8,
    `u64` Nullable(UInt64),
    `f` Float32,
    `d` Float64,
    `dec` Decimal(10, 2),
    `dt` Date,
    `dt32` Nullable(Date32),
    `ts` DateTime,
    `ts_tz` DateTime('UTC'),
    `ts64` DateTime64(3),
    `s` String,
    `fs` FixedString(4),
    `lc` LowCardinality(String),
    `lcn` LowCardinality(Nullable(String)),
    `e` Enum8('red' = 1, 'it\'s' = 2),
    `b` Bool,
    `u` UUID,
    `ip4` IPv4,
    `ip6` IPv6,
    `arr` Array(Int32),
    `m` Map(String, UInt8),
    `tup` Tuple(
        a Int32,
        b String),
    `j` JSON,
    `mat` UInt64 MATERIALIZED id * 2,
    `al` UInt64 ALIAS id + 1,
    `def` String DEFAULT 'x' COMMENT 'with, comma',
    `cod` UInt32 CODEC(ZSTD(1)),
    INDEX idx_s s TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
PRIMARY KEY (id)
ORDER BY (id, ts)
SETTINGS index_granularity = 8192
COMMENT 'probe'
;
CREATE TABLE adapt_probe.`no key`
(
    `a` Nullable(Decimal128(4)),
    `s` String
)
ENGINE = MergeTree
ORDER BY s
;
CREATE TABLE adapt_probe.by_function
(
    `ts` DateTime
)
ENGINE = MergeTree
ORDER BY toDate(ts)
;
CREATE VIEW adapt_probe.v
(
    `id` UInt32
)
AS SELECT id
FROM adapt_probe.t
;
EOF
)

if [[ "${result}" != "${expected}" ]]; then
  echo "unexpected translation (expected < > result):"
  diff <(echo "${expected}") <(echo "${result}")
  exit 1
fi

# Into ClickHouse again: only the names change, and the views are removed
expected=$(cat <<'EOF'
SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO';
CREATE DATABASE IF NOT EXISTS `adapt_probe`
ENGINE = Atomic;
CREATE TABLE `t`
(
    `id` UInt32,
    `dec` Decimal(10, 2)
)
ENGINE = MergeTree
ORDER BY (id, dec)
SETTINGS index_granularity = 8192;
CREATE TABLE `no key`
(
    `s` String
)
ENGINE = MergeTree
ORDER BY tuple();
EOF
)
result=$(python3 -I "${translator}" --to-clickhouse <<'EOF'
SET SQL_MODE='NO_AUTO_VALUE_ON_ZERO';
CREATE DATABASE adapt_probe
ENGINE = Atomic
;
CREATE TABLE adapt_probe.t
(
    `id` UInt32,
    `dec` Decimal(10, 2)
)
ENGINE = MergeTree
ORDER BY (id, dec)
SETTINGS index_granularity = 8192
;
CREATE TABLE adapt_probe.`no key`
(
    `s` String
)
ENGINE = MergeTree
ORDER BY tuple()
;
CREATE VIEW adapt_probe.v
(
    `id` UInt32
)
AS SELECT id
FROM adapt_probe.t
;
EOF
)
if [[ "${result}" != "${expected}" ]]; then
  echo "unexpected translation into ClickHouse (expected < > result):"
  diff <(echo "${expected}") <(echo "${result}")
  exit 1
fi
echo "ClickHouse schema translated as expected"
