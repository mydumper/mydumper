#!/bin/bash
#
# Issue #2282: the options removed since v1.0 must warn instead of failing,
# on the command line and in the config file.
#
#  - myloader --no-schema (renamed to --no-schemas in v1.0.1) is accepted
#    and applied as --no-schemas.
#  - It is not shown in --help.
#  - It prints one warning that names its replacement.
#
# Needs no server: --print-defaults exits before connecting. To get the
# warning, myloader reads an empty directory and fails after printing it.
#
# Usage: test/test_removed_options.sh <myloader>

set -uo pipefail

myloader_bin="${1:-./myloader}"

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

empty_cnf="${workdir}/empty.cnf"
: > "${empty_cnf}"

removed_cnf="${workdir}/removed.cnf"
cat > "${removed_cnf}" <<'EOF'
[myloader]
no-schema = 1
EOF

mkdir -p "${workdir}/empty_dir"

warning="--no-schema was removed in v1.0.1 and is deprecated: it is applied as --no-schemas, use that instead"

failures=0

fail()
{
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

# expect_applied <description> <command...>
expect_applied()
{
  local description="$1"
  shift
  local output status
  output="$("$@" --print-defaults 2>&1)"
  status=$?
  [[ ${status} -eq 0 ]] || fail "${description}: exited with ${status}: ${output}"
  grep -qE '^no-schemas += TRUE$' <<<"${output}" || fail "${description}: --no-schemas is not set"
}

# expect_one_warning <description> <command...>
expect_one_warning()
{
  local description="$1"
  shift
  local output count
  output="$(timeout 60 "$@" -d "${workdir}/empty_dir" 2>&1)"
  grep -q 'Unknown option' <<<"${output}" && fail "${description}: the option was not accepted: ${output}"
  count="$(grep -F "WARNING **: " <<<"${output}" | grep -cF -- "${warning}")"
  [[ "${count}" -eq 1 ]] || fail "${description}: expected one warning '${warning}', found ${count}: ${output}"
}

expect_applied "command line" "${myloader_bin}" --defaults-file "${empty_cnf}" --no-schema
expect_applied "config file" "${myloader_bin}" --defaults-file "${removed_cnf}"

expect_one_warning "command line, given twice" \
  "${myloader_bin}" --defaults-file "${empty_cnf}" --no-schema --no-schema
expect_one_warning "config file" "${myloader_bin}" --defaults-file "${removed_cnf}"
expect_one_warning "command line and config file" "${myloader_bin}" --defaults-file "${removed_cnf}" --no-schema

help="$("${myloader_bin}" --defaults-file "${empty_cnf}" --help 2>&1)"
grep -qE -- '^ +--no-schema ' <<<"${help}" && fail "--help shows --no-schema"
grep -qE -- '^ +--no-schemas ' <<<"${help}" || fail "--help does not show --no-schemas"
grep -q 'Removed' <<<"${help}" && fail "--help shows the removed options group"

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi

echo "removed options regression passed"
