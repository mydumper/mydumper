#!/usr/bin/env bash
# The LOAD DATA statements read the converted columns into variables named
# after their position, and double the backticks of the column names.
# myloader --checksum=fail then checks that the restored rows are the source.
set -eu

if [ "$1" -ne 0 ]; then
  exit "$1"
fi

statement() { grep -hF "INTO TABLE \`$1\` " /tmp/data/specific_56.*.0*.sql; }

if grep -Eiq '`id` uuid([ ,]|$)' /tmp/data/specific_56.var_names-schema.sql; then
  statement var_names | grep -q '`id`=CONVERT(@mydumper_col_0 USING UTF8MB4)'
fi
statement var_names | grep -q '`mydumper_col_0`=UNHEX(@mydumper_col_1)'
statement var_names | grep -q '`mydumper_native_0`=UNHEX(@mydumper_col_2)'
statement 'odd``names' | grep -qF '`pay``load`=UNHEX(@mydumper_col_2)'
statement 'odd``names' | grep -qF '`plain``text`'
statement on_insert | grep -qF '`id`,'
