#!/usr/bin/env bash
# Prints the binary log coordinates, as file:position, of the server myloader
# restores to. Prints nothing when that server writes no binary log (TiDB, or
# log_bin disabled), so the --enable-binlog tests can skip their check.
type mysql_replica >/dev/null 2>&1 || mysql_replica() { mysql "$@"; }

[ "$(mysql_replica -N -e 'SELECT @@log_bin' 2>/dev/null)" = "1" ] || exit 0
# SHOW MASTER STATUS was removed in MySQL 8.4, which has SHOW BINARY LOG STATUS
# from 8.2; MariaDB and older MySQL only have SHOW MASTER STATUS
{ mysql_replica -N -e 'SHOW BINARY LOG STATUS' 2>/dev/null ||
  mysql_replica -N -e 'SHOW MASTER STATUS' 2>/dev/null; } | awk 'NR == 1 { print $1 ":" $2 }'
