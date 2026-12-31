[![CircleCI](https://circleci.com/gh/mydumper/mydumper/tree/master.svg?style=svg)](https://circleci.com/gh/mydumper/mydumper/tree/master)

 # What is MyDumper?
MyDumper is a MySQL Logical Backup Tool. It has 2 tools:
* `mydumper` which is responsible to export a consistent backup of MySQL databases
* `myloader` reads the backup from mydumper, connects to the destination database and imports the backup.

Both tools use multithreading capabilities.
<br>MyDumper is Open Source and maintained by the community, it is not a Percona, MariaDB or MySQL product.

# Why do we need MyDumper?
* Parallelism (hence, speed) and performance (avoids expensive character set conversion routines, efficient code overall)
* Easier to manage output (separate files for tables, dump metadata, etc, easy to view/parse data)
* Consistency - maintains snapshot across all threads, provides accurate master and slave log positions, etc
* Manageability - supports PCRE for specifying database and tables inclusions and exclusions

# Documentation
[Official Documentation](https://mydumper.github.io/mydumper/) (work in progress)
[Machine JSON Logging](./README-machine-log.md)

## How to install mydumper/myloader?

[This sections has been migrated](https://mydumper.github.io/mydumper/docs/html/installing.html) 

## Dependencies for building MyDumper

[This sections has been migrated](https://mydumper.github.io/mydumper/docs/html/installing.html#compilation-requirements) 

### Build Docker image
You can download the [official docker image](https://hub.docker.com/r/mydumper/mydumper) or you can build the Docker image either from local sources or directly from Github sources with [the provided Dockerfile](./docker/Dockerfile).
```shell
docker build --build-arg CMAKE_ARGS='-DWITH_ZSTD=ON' -t mydumper \
    https://github.com/mydumper/mydumper.git#master:docker
```
Keep in mind that the main purpose the Dockerfile addresses is development and build from source locally. It might not be optimal for distribution purposes, but can also work as a quick build and run solution with the above one-liner, though.

# How to use MyDumper

See [Usage](https://mydumper.github.io/mydumper/docs/html/mydumper_usage.html)

## How does consistent snapshot work?

This is all done following best MySQL practices and traditions:

* As a precaution, slow running queries on the server either abort the dump, or get killed
* Global read lock is acquired ("FLUSH TABLES WITH READ LOCK")
* Various metadata is read ("SHOW SLAVE STATUS","SHOW MASTER STATUS")
* Other threads connect and establish snapshots ("START TRANSACTION WITH CONSISTENT SNAPSHOT")
** On pre-4.1.8 it creates a dummy InnoDB table, and reads from it.
* Once all worker threads announce the snapshot establishment, master executes "UNLOCK TABLES" and starts queueing jobs.

This for now does not provide consistent snapshots for non-transactional engines - support for that is expected in 0.2 :)

## How to exclude (or include) databases?

[This sections has been migrated](https://mydumper.github.io/mydumper/docs/html/examples.html#regex) 

## How to use --exec?

You can execute external commands with --exec like this:

```bash
 mydumper --exec "/usr/bin/gzip FILENAME"
```

--exec is single threaded, similar implementation than Stream. The exec program must be an absolute path. FILENAME will be replaced by the filename that you want to be processed. You can set FILENAME in any place as an argument.

## Defaults file

The default file (aka: --defaults-file parameter) is starting to be more important in MyDumper
- mydumper and myloader sections:

```bash
[mydumper]
host = 127.0.0.1
user = root
password = p455w0rd
database = db
rows = 10000
string-pk-planner = auto
string-pk-planner-timeout = 30
string-pk-planner-max-probes = 64
string-pk-planner-max-prefixes = 256
string-pk-planner-min-rows = 1000000
string-pk-planner-target-rows-per-prefix = 0

[myloader]
host = 127.0.0.1
user = root
password = p455w0rd
database = new_db
optimize-keys = AFTER_IMPORT_PER_TABLE
```

- Variables for mydumper and myloader executions:

Prior to v0.14.0-1:
```bash
[mydumper_variables]
wait_timeout = 300
sql_mode = ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION

[myloader_variables]
long_query_time = 300
innodb_flush_log_at_trx_commit = 0
```
From to v0.14.0-1:
```bash
[mydumper_session_variables]
wait_timeout = 300
sql_mode = ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION

[mydumper_global_variables]
sync_binlog = 0
slow_query_log = OFF

[myloader_session_variables]
long_query_time = 300

[myloader_global_variables]
sync_binlog = 0
innodb_flush_log_at_trx_commit = 0
```

### Checking the config files: --strict-config

By default, a `--defaults-file` or `--defaults-extra-file` that cannot be loaded only logs a warning and the
run goes on without it, and unknown options in the `[mydumper]` / `[myloader]` groups are ignored. With
`--strict-config` (on the command line, or `strict-config = 1` in the `[mydumper]` or `[myloader]` group of the
defaults file) they stop with an error when:

- a config file cannot be loaded (for instance a UTF-8 BOM, or a key before the first group);
- the program's group has an unknown option;
- a value is not applied as written: a value for an option that takes none (`no-data = 0` enables
  `--no-data`), or the keys after a value starting with `-`, which ends the options (`routines = --`).

mydumper also checks the masking rules of the ``[`db`.`table`]`` sections, `columns_on_select_replace` and the
masquerade functions, against the table: a rule for a column that is not in the dump, such as a mistyped name, logs a
warning, and stops the dump with `--strict-config`. The names are case-sensitive. A mistyped database or table name in
the section itself is not detected.

The masquerade functions are applied in every `--format`. `apply` and `constant` are SQL expressions: with `LOAD_DATA`
and `CSV` they are in the `SET` clause of the `LOAD DATA` statement, in the `.sql` file, and the `.dat` file has the value
of the column (`apply`) or NULL (`constant`), so another program that reads the `.dat` file does not see their result.

The per-product groups, such as `[myloader_mysql_8]`, are checked the same way when they are read, after
connecting, and only the ones that match the server. Use `--print-defaults` to check the other groups without connecting.

### Binary log during restore

By default myloader runs `SET SESSION SQL_LOG_BIN = 0`, so the restore is not written to the binary log. `--enable-binlog` (or `enable-binlog` in the `[myloader]` section) changes this, and overrides any `SQL_LOG_BIN` in `[myloader_session_variables]`:

- `--enable-binlog=0`: `SET SESSION SQL_LOG_BIN = 0`.
- `--enable-binlog` or `--enable-binlog=1`: myloader leaves `SQL_LOG_BIN` as it is, so no privilege is needed to change it, as on RDS. It stops when `@@SESSION.SQL_LOG_BIN` is 0, because the restore would not be written to the binary log.
- `--enable-binlog=2`: `SET SESSION SQL_LOG_BIN = 1`, whatever `@@SESSION.SQL_LOG_BIN` is. This needs the privilege to change `SQL_LOG_BIN`.

For Aurora/MySQL 5.7 restores where `SET SESSION SQL_LOG_BIN = 0` is rejected, use:

```bash
[myloader]
source-control-command = AWS
aws-session-command = CALL mysql.rds_disable_session_binlog()
```

`aws-session-command` is executed on every myloader connection after the normal session setup. You can repeat the option on multiple lines in the config file, or pass multiple statements separated by `;\n`.
When `--source-control-command=AWS` is set, `--enable-binlog` is ignored and myloader uses the AWS session binlog call instead.
See [`myloader.cnf`](https://github.com/mydumper/mydumper/blob/master/mydumper.cnf) for a complete sample.

Examples:

```ini
[myloader]
source-control-command = AWS
aws-session-command = CALL mysql.rds_disable_session_binlog()
aws-session-command = SET SESSION some_aws_setting = 1
aws-session-command = CALL mysql.some_other_aws_proc()
```

```bash
myloader \
  --source-control-command=AWS \
  --aws-session-command='CALL mysql.rds_disable_session_binlog()' \
  --aws-session-command='SET SESSION some_aws_setting = 1' \
  --aws-session-command='CALL mysql.some_other_aws_proc()'
```

For very large tables with string primary keys, `mydumper` has a bounded
metadata-assisted planner that seeds prefix-based root chunks before falling
back to the existing recursive splitter. The defaults keep the current
behavior as a safe fallback, but you can tune the planner with:

* `--string-pk-planner=auto|metadata|recursive`
* `--string-pk-planner-timeout=<seconds>`
* `--string-pk-planner-max-probes=<n>`
* `--string-pk-planner-max-prefixes=<n>`
* `--string-pk-planner-min-rows=<n>`
* `--string-pk-planner-target-rows-per-prefix=<n>`

The planner works with three orthogonal bounds:

* `--string-pk-planner-target-rows-per-prefix` sets the desired chunk size, in
  rows. When `0` (the default) the target is derived as
  `table_rows / --string-pk-planner-max-prefixes`; a positive value is used
  directly. The planner deepens prefixes (uses more leading characters) until
  each prefix's estimated row count is at or under this target.
* `--max-char-size` (default 2) caps how many leading characters a prefix may
  use, i.e. the maximum planning depth. A larger value allows finer chunks on
  skewed key distributions at the cost of more `EXPLAIN` probes before export.
* `--string-pk-planner-max-prefixes` caps the total number of prefix chunks.

The planner starts from the single-character cover and then deepens greedily:
it repeatedly takes the single hottest prefix that is still over target and
lengthens it by one character (replacing it with its non-empty children),
leaving prefixes that are already at or under target untouched. Because it
drills only into hot regions instead of expanding every prefix uniformly, the
number of `EXPLAIN` probes scales with the number of chunks produced rather
than with `alphabet_size ^ depth` — deep chunking on a skewed key stays cheap.

A prefix stops growing when it reaches the target, hits the `--max-char-size`
length ceiling, or can no longer be split without exceeding
`--string-pk-planner-max-prefixes`; in the last two cases it remains a root as
is. The single-character seed is always retained, so coverage stays complete
and the table is never collapsed to a single chunk. The row targeting is
best-effort because depth is chosen from `EXPLAIN` estimates; skewed data or a
single dominant primary-key value may leave some chunks above the target.

The effective target is also used as the per-chunk row target at dump time: any
root the planner had to leave over target (because of the length ceiling or the
prefix budget) is subdivided further by the runtime string splitter while
dumping, so chunks approach the target even when the planner alone could not
reach it.

The `String PK planner selected metadata-assisted prefix chunks ...` log line
reports the achieved root count, deepest prefix length, and effective target so
you can confirm the planner produced the parallelism you expect.

Tuning for a very large (e.g. 30TB) table: set
`--string-pk-planner=metadata`, pick a `--string-pk-planner-target-rows-per-prefix`
that matches your desired per-chunk size (or leave it `0` and size via
`--string-pk-planner-max-prefixes`), and set `--string-pk-planner-max-prefixes`
high enough to hold the number of chunks that target implies (roughly
`table_rows / target`). With greedy deepening, `--max-char-size` can be raised
comfortably (e.g. `4`–`8`) to give hot prefixes room to reach the target; the
probe cost is governed by the number of chunks, not the depth ceiling, so a
larger ceiling is cheap as long as `--string-pk-planner-max-prefixes` is the
real bound. If you leave `--string-pk-planner-timeout` and
`--string-pk-planner-max-probes` at `0` (no planning-cost bounds), the planner
runs to completion using `EXPLAIN`-only probes and never falls back to the
`SELECT`-based recursive splitter.

- Per table sections:
```bash
[`db`.`table`]
where = column > 20
limit = 10000

[`myd_test`.`t`]
columns_on_select=qty,price+20
columns_on_insert=qty,price
```

`engine` sets the storage engine myloader creates the table with, replacing the
one in the schema file (also on its partitions), or adding it when the schema
file has none, as when the backup was taken with `ANSI` in `sql_mode`:
```bash
[`db`.`table`]
engine = RocksDB
```
A table without an engine in its schema file and without `engine` is created
with the `default_storage_engine` of `[myloader_session_variables]`, else of
`[myloader_global_variables]`, else of the server. That engine decides, like
the one in the schema file, whether `--optimize-keys` creates the indexes after
loading the data (`--optimize-keys-engines`, compared case-insensitively).

### Skipping some indexes or constraints: --skip-indexes and --skip-constraints

`--skip-indexes` and `--skip-constraints` of myloader (not restored) and of
mydumper (removed from the CREATE TABLE of the dump) take a value:

- no value, `1` or `true`: every secondary index or every constraint, as before;
  `0` or `false`: none;
- a comma separated list of element types, case-insensitive: `UNIQUE`,
  `SECONDARY`, `FULLTEXT` and `SPATIAL` for `--skip-indexes`, `FOREIGN` and
  `CHECK` for `--skip-constraints`;
- and of names in backticks: index names for `--skip-indexes`, FOREIGN KEY
  and CHECK constraint names for `--skip-constraints`. A name can have commas
  or spaces, and a backtick in it is written twice.

Give a value with `=`, quoted for the shell: ``--skip-indexes='FULLTEXT,`idx_title`'``
(`--skip-indexes FULLTEXT` also works, as the next argument is taken when it
does not start with `-`). The PRIMARY KEY can not be skipped, and an index whose
first column is the AUTO_INCREMENT column is always kept, as the column needs
it. A skipped index that backs a FOREIGN KEY that is kept is reported: the
server creates an index for the FOREIGN KEY.

In the config file, `[myloader]` and `[mydumper]` take the same values, and
for myloader a table section too, over the global value; a name of a table
section (not of a wildcard one) that the table does not have is reported:
```bash
[myloader]
skip-indexes = FULLTEXT,SPATIAL

[`db`.`big_table`]
skip-indexes = SECONDARY,`idx_created_at`
skip-constraints = CHECK

[`db`.`small_table`]
skip-indexes = 0
```
myloader still creates the indexes and FOREIGN KEYs that are not skipped after
the data, as `--optimize-keys` says. mydumper leaves every other index and
constraint in the CREATE TABLE.

`split-partitions` dumps the partitions of the table in separate files, like
`--split-partitions`, and `split-partitions = 0` turns the global option off
for the table. `partition_regex` dumps only the partitions whose name matches
it, with or without `split-partitions`. The global `--partition-regex` requires
`--split-partitions`, and a table's `partition_regex` replaces it:
```bash
[`db`.``]
split-partitions = 1

[`db`.`table`]
partition_regex = (p1|p3)
```

`--partition-per-file` (or `partition-per-file = 1` in a table section) dumps
each partition into its own data files: `db.table.X.sql`, and its `-F` sub
parts `db.table.X.N.sql`, only hold rows of one partition. It implies
`split-partitions`, unless the table section sets `split-partitions = 0`, and
can be used with `--partition-regex`. `X` is the position of the partition in
the table (`PARTITION_ORDINAL_POSITION` - 1, whatever partitions the regex
dumps), and the table section of the metadata file maps each number to its
partition, also for empty partitions, which have no file:
```bash
[`db`.`table`]
real_table_name=table
rows = 700
partition_00000 = p0
partition_00001 = p1
```

The table section of the metadata file also tells how the data files of a table
that was split are numbered, and `myloader` uses it to restore them in the order
of the keys:
```bash
[`db`.`table`]
real_table_name=table
rows = 700
data_files_order = BITWISE
```
* `BITWISE`: the chunk size changes during the backup. Each time that a chunk is
  split, the half with the higher keys gets the number plus 2^depth.
* `SEQUENTIAL`: the number grows with the keys, as with a fixed `--rows=N`,
  `--partition-per-file` or `--split-string-pk`. With a fixed `--rows`, the tables with a composite key
  that has more than 2 rows per value of its first column are split by halves,
  and are `BITWISE`.

Without it, as in the backups of older versions, `myloader` uses `BITWISE`.

### Invisible columns: --skip-invisible-columns

mydumper dumps the values of the invisible columns (MySQL 8.0.23, MariaDB 10.3),
so the INSERT of a table with invisible columns names its columns.
`--skip-invisible-columns` does not dump them, and the tables without generated
columns have an INSERT without column list again. It can be set per table,
over the global value:
```bash
[mydumper]
skip-invisible-columns = 1

[`db`.`table`]
skip-invisible-columns = 0
```
Only the values are skipped: the invisible columns are still in the CREATE
TABLE, and get NULL, their default or a new AUTO_INCREMENT value in the restored
table. `CHECKSUM TABLE` reads the invisible columns too, so the `--data-checksums`
of these tables will not match when those values differ. `columns_on_select` and
`columns_on_insert` are used as given.

IMPORTANT: when using options that don't require an argument like: --no-data or --events, you need to set any value to those variables which will always indicate: TRUE/ON/ENABLE. It is a MISCONCEPTION if you think that adding `--no-data=0` will export data:
```
[mydumper]
no-data=0
```
Will NOT export the data as no-data is being specified. `skip-indexes` and
`skip-constraints` take a value: `skip-indexes=0` skips nothing.


# Misc

## Versioning

mydumper is versioned MAJOR.MINOR.PATCH-revision.

Even patch versions indicate a pre-release. [More info](https://github.com/mydumper/mydumper/wiki/Versioning).
