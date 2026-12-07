#!/usr/bin/env bash
# Without --enable-binlog, SQL_LOG_BIN=1 in [myloader_session_variables] is used: the restore is written to the binary log.
# See issue #2293.
bash test/binlog_check.sh specific_61 "${1:-0}" written
