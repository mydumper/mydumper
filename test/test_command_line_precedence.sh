#!/bin/bash
#
# Issue #2471: an option on the command line wins over the same option in a
# config file, the --defaults-file and the --defaults-extra-file. The config
# file was parsed after the command line and overrode it, so with the installed
# /etc/mydumper.cnf, --set-names=binary,binary dumped with utf8mb4 from
# MySQL 8. Options that are only in the config file are still applied.
#
# Needs no server: --print-defaults exits before connecting. The per-product
# sections ([mydumper_mysql_8]...) are parsed after connecting, by the same
# code; test/test_binary_introducer.sh runs against them with the installed
# config file.
#
# Usage: test/test_command_line_precedence.sh <mydumper> <myloader>

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

cnf="${workdir}/my.cnf"
cat > "${cnf}" <<'EOF'
[mydumper]
threads = 2
rows = 1000
set-names = utf8mb4,utf8mb4
[myloader]
threads = 2
queries-per-transaction = 50
EOF
extra="${workdir}/extra.cnf"
cat > "${extra}" <<'EOF'
[mydumper]
threads = 3
[myloader]
threads = 3
EOF

failures=0

# expect <description> <regex, one per line of --print-defaults> <command...>
expect()
{
  local description="$1" pattern="$2"
  shift 2
  local output
  if ! output="$(timeout 60 "$@" --print-defaults 2>&1)"; then
    echo "FAIL: ${description}: exited with an error: ${output}" >&2
    failures=$((failures + 1))
  elif ! grep -qE -- "${pattern}" <<<"${output}"; then
    echo "FAIL: ${description}: no line matching '${pattern}' in:" >&2
    grep -E "^($(cut -d' ' -f1 <<<"${pattern#^}"))" <<<"${output}" | sed 's/^/      /' >&2
    failures=$((failures + 1))
  fi
}

for bin in "${mydumper_bin}" "${myloader_bin}"; do
  name="$(basename "${bin}")"
  expect "${name}: threads from the config file" '^threads +=  *2$' "${bin}" --defaults-file="${cnf}"
  expect "${name}: --threads 5 wins" '^threads +=  *5$' "${bin}" --defaults-file="${cnf}" --threads 5
  expect "${name}: --threads=5 wins" '^threads +=  *5$' "${bin}" --defaults-file="${cnf}" --threads=5
  expect "${name}: -t 5 wins" '^threads +=  *5$' "${bin}" --defaults-file="${cnf}" -t 5
  expect "${name}: the extra file wins over the defaults file" '^threads +=  *3$' \
    "${bin}" --defaults-file="${cnf}" --defaults-extra-file="${extra}"
  expect "${name}: -t 5 wins over the extra file" '^threads +=  *5$' \
    "${bin}" --defaults-file="${cnf}" --defaults-extra-file="${extra}" -t 5
done

# Other options of the section are still applied
expect "mydumper: rows from the config file with -t 5" '^rows +=  *1000:1000:1000$' "${mydumper_bin}" --defaults-file="${cnf}" -t 5
expect "mydumper: --rows wins" '^rows +=  *7:7:7$' "${mydumper_bin}" --defaults-file="${cnf}" --rows 7:7:7
expect "myloader: queries-per-transaction from the config file with -t 5" '^queries-per-transaction +=  *50$' \
  "${myloader_bin}" --defaults-file="${cnf}" -t 5
# An option handled by a callback
expect "mydumper: set-names from the config file" 'utf8mb4,utf8mb4$' "${mydumper_bin}" --defaults-file="${cnf}"
expect "mydumper: --set-names=binary,binary wins" '^[a-z-]+ += +binary,binary$' \
  "${mydumper_bin}" --defaults-file="${cnf}" --set-names=binary,binary

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi
echo "The command line wins over the config files"
