#!/usr/bin/env bash
# Without --enable-binlog, myloader sets SQL_LOG_BIN=0: the restore is not written to the binary log.
# See issue #2293.
bash test/binlog_pre.sh specific_62
