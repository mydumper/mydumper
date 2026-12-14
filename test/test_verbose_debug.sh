#!/bin/bash
#
# Issue #2343: --debug and --verbose must agree, in mydumper and myloader.
#
#  - --debug prints the debug messages without G_MESSAGES_DEBUG. Before GLib
#    2.72 (el7 to el9, focal, bullseye, buster) it printed nothing, and the
#    debug messages written while the defaults file is loaded were lost on
#    every GLib version.
#  - --debug sets verbosity to 4 in both tools (myloader used 3).
#  - --verbose 4 does not print debug messages, not even with
#    G_MESSAGES_DEBUG set: only --debug does.
#  - --debug set in the defaults file works as on the command line.
#  - --print-defaults prints verbose as a number, not as TRUE.
#
# Needs no server: every run passes --help, which exits before connecting.
#
# Usage: test/test_verbose_debug.sh <mydumper> <myloader>

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

# The fix must not depend on the caller's environment.
unset G_MESSAGES_DEBUG

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

empty_cnf="${workdir}/empty.cnf"
: > "${empty_cnf}"

debug_cnf="${workdir}/debug.cnf"
cat > "${debug_cnf}" <<'EOF'
[mydumper]
debug = TRUE
[myloader]
debug = TRUE
EOF

verbose3_cnf="${workdir}/verbose3.cnf"
cat > "${verbose3_cnf}" <<'EOF'
[mydumper]
verbose = 3
[myloader]
verbose = 3
EOF

failures=0

fail()
{
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

# expect_debug <yes|no> <description> <command...>
expect_debug()
{
  local expected="$1" description="$2"
  shift 2
  local output
  output="$("$@" 2>&1)"
  if grep -q 'DEBUG' <<<"${output}"; then
    [[ "${expected}" == yes ]] || fail "${description}: unexpected debug output"
  else
    [[ "${expected}" == no ]] || fail "${description}: no debug output"
  fi
}

# expect_defaults <verbose> <debug> <description> <command...>
expect_defaults()
{
  local verbose="$1" debug="$2" description="$3"
  shift 3
  local output
  output="$("$@" --print-defaults --help 2>&1)"
  grep -qE "^verbose +=  ?${verbose}$" <<<"${output}" ||
    fail "${description}: --print-defaults does not show verbose = ${verbose}"
  if [[ "${debug}" == TRUE ]]; then
    grep -qE '^debug +=  ?TRUE$' <<<"${output}" ||
      fail "${description}: --print-defaults does not show debug = TRUE"
  else
    grep -qE '^# debug +=  ?FALSE$' <<<"${output}" ||
      fail "${description}: --print-defaults does not show debug = FALSE"
  fi
}

for tool in mydumper myloader; do
  bin_var="${tool}_bin"
  bin="${!bin_var}"

  expect_debug yes "${tool} --debug" \
    "${bin}" --defaults-file "${empty_cnf}" --debug --help
  expect_debug no "${tool} --verbose 4" \
    "${bin}" --defaults-file "${empty_cnf}" --verbose 4 --help
  expect_debug no "${tool} -v 4" \
    "${bin}" --defaults-file "${empty_cnf}" -v 4 --help
  expect_debug no "${tool} -v 4 with G_MESSAGES_DEBUG=all" \
    env G_MESSAGES_DEBUG=all "${bin}" --defaults-file "${empty_cnf}" -v 4 --help
  expect_debug yes "${tool} -v 4 --debug" \
    "${bin}" --defaults-file "${empty_cnf}" -v 4 --debug --help
  expect_debug no "${tool} -v 3" \
    "${bin}" --defaults-file "${empty_cnf}" -v 3 --help
  expect_debug no "${tool} without options" \
    "${bin}" --defaults-file "${empty_cnf}" --help

  expect_defaults 2 FALSE "${tool} without options" \
    "${bin}" --defaults-file "${empty_cnf}"
  expect_defaults 3 FALSE "${tool} -v 3" \
    "${bin}" --defaults-file "${empty_cnf}" -v 3
  expect_defaults 3 FALSE "${tool} verbose = 3 in the defaults file" \
    "${bin}" --defaults-file "${verbose3_cnf}"
  expect_defaults 4 TRUE "${tool} --debug" \
    "${bin}" --defaults-file "${empty_cnf}" --debug
  expect_defaults 4 FALSE "${tool} -v 4" \
    "${bin}" --defaults-file "${empty_cnf}" -v 4
  expect_defaults 4 TRUE "${tool} debug options in the defaults file" \
    "${bin}" --defaults-file "${debug_cnf}"
done

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi

echo "verbose/debug regression passed"
