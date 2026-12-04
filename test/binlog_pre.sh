#!/usr/bin/env bash
# Shared pre_myloader.sh of the --enable-binlog tests (issue #2293): records
# the binary log position before myloader runs. Usage: binlog_pre.sh <case>
bash "$(dirname "$0")/binlog_position.sh" > "/tmp/$1.binlog_position"
