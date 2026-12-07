#!/usr/bin/env bash
# --enable-binlog=0 overrides SQL_LOG_BIN=1 in [myloader_session_variables]: the restore is not written to the binary log.
# See issue #2293.
bash test/binlog_check.sh specific_60 "${1:-0}" not_written
