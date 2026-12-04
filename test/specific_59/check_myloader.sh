#!/usr/bin/env bash
# --enable-binlog=2 sets SQL_LOG_BIN=1: the restore is written to the binary log.
# See issue #2293.
bash test/binlog_check.sh specific_59 "${1:-0}" written
