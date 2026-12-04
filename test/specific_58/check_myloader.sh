#!/usr/bin/env bash
# --enable-binlog overrides SQL_LOG_BIN=0 in [myloader_session_variables], as in the default mydumper.cnf: the restore is written to the binary log.
# See issue #2293.
bash test/binlog_check.sh specific_58 "${1:-0}" written
