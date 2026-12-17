#!/bin/bash
#
# Issue #2361: --strict-config makes mydumper and myloader fail, instead of
# warning or ignoring, when a config file cannot be loaded, or the program's
# section has an unknown option or a value that is not applied as written.
# Without it nothing changes: a file that GKeyFile cannot load, such as some
# MySQL option files, is still accepted with a warning.
#
# Needs no server: --print-defaults exits before connecting. The per-product
# sections ([mydumper_mysql_8]...) are parsed after connecting, by the same
# code, so they are not tested here.
#
# Usage: test/test_strict_config.sh <mydumper> <myloader>

set -uo pipefail

mydumper_bin="${1:-./mydumper}"
myloader_bin="${2:-./myloader}"

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

# Every run names its --defaults-file: otherwise /etc/mydumper.cnf, if any, is read
empty="${workdir}/empty.cnf"
: > "${empty}"

failures=0

fail()
{
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

# expect <exit: 0 or fail> <message regex or ''> <description> <command...>
expect()
{
  local expected="$1" pattern="$2" description="$3"
  shift 3
  local output status
  output="$(timeout 60 "$@" --print-defaults 2>&1)"
  status=$?
  if [[ "${expected}" == 0 && ${status} -ne 0 ]]; then
    fail "${description}: exited with ${status}: ${output}"
  elif [[ "${expected}" == fail && ${status} -eq 0 ]]; then
    fail "${description}: exited with 0"
  fi
  if [[ -n "${pattern}" ]] && ! grep -qE -- "${pattern}" <<<"${output}"; then
    fail "${description}: no message matching '${pattern}': ${output}"
  fi
}

# Valid for both programs: options of both, a key without value, per-product
# sections, variables, a table section, and sections of other programs
good="${workdir}/good.cnf"
cat > "${good}" <<'EOF'
[client]
user = root

[mysqld]
skip-name-resolve

[mydumper]
threads = 2
routines
no-data = 1
long-query-guard = 60

[myloader]
threads = 2
skip-triggers = 1
optimize-keys = AFTER_IMPORT_PER_TABLE

[mydumper_mysql_8]
set-names = utf8mb4,utf8mb4

[myloader_mysql_8]
max-threads-for-schema-creation = 1

[myloader_session_variables_mariadb]
UNIQUE_CHECKS = 1

[`app`.`users`]
`email` = random_string
where = id > 10
EOF

# A key name that GKeyFile rejects
bad_syntax="${workdir}/bad_syntax.cnf"
cat > "${bad_syntax}" <<'EOF'
[mydumper]
key[bar baz] = 1

[myloader]
threads = 2
EOF

# A file with masking rules that GKeyFile rejects: a UTF-8 BOM
masking_bom="${workdir}/masking_bom.cnf"
printf '\xef\xbb\xbf[mydumper]\nthreads = 3\n\n[`app`.`users`]\n`email` = random_string\n' > "${masking_bom}"

unknown_option="${workdir}/unknown_option.cnf"
cat > "${unknown_option}" <<'EOF'
[mydumper]
not-an-option = 1

[myloader]
not-an-option = 1
EOF

value_for_no_arg="${workdir}/value_for_no_arg.cnf"
cat > "${value_for_no_arg}" <<'EOF'
[mydumper]
no-data = 0

[myloader]
no-data = 0
EOF

# A value starting with '-' after an option without value ends the options:
# the keys after it are not applied
dash_value="${workdir}/dash_value.cnf"
cat > "${dash_value}" <<'EOF'
[mydumper]
routines = --
no-data = 1

[myloader]
no-data = --
skip-triggers = 1
EOF

# strict-config set in the defaults file applies to the extra file
strict_in_file="${workdir}/strict_in_file.cnf"
cat > "${strict_in_file}" <<'EOF'
[mydumper]
strict-config = 1

[myloader]
strict-config = 1
EOF

for program in mydumper myloader; do
  bin_var="${program}_bin"
  bin="${!bin_var}"

  expect 0 '' "${program}: good file" "${bin}" --defaults-file "${good}"
  expect 0 '' "${program}: good file, --strict-config" "${bin}" --strict-config --defaults-file "${good}"
  expect 0 '' "${program}: good extra file, --strict-config" \
    "${bin}" --strict-config --defaults-file "${empty}" --defaults-extra-file "${good}"

  expect 0 'Failed to load config file' "${program}: bad syntax" "${bin}" --defaults-file "${bad_syntax}"
  expect fail 'strict-config: config file .*bad_syntax.cnf could not be loaded' \
    "${program}: bad syntax, --strict-config" "${bin}" --strict-config --defaults-file "${bad_syntax}"

  expect 0 'Failed to load config file' "${program}: masking file not loaded" \
    "${bin}" --defaults-file "${good}" --defaults-extra-file "${masking_bom}"
  expect fail 'strict-config: config file .*masking_bom.cnf could not be loaded' \
    "${program}: masking file not loaded, --strict-config" \
    "${bin}" --strict-config --defaults-file "${good}" --defaults-extra-file "${masking_bom}"

  expect 0 '' "${program}: unknown option" "${bin}" --defaults-file "${unknown_option}"
  expect fail "option parsing failed in \\[${program}\\] .*Unknown option --not-an-option" \
    "${program}: unknown option, --strict-config" "${bin}" --strict-config --defaults-file "${unknown_option}"

  expect 0 '' "${program}: value for an option without value" "${bin}" --defaults-file "${value_for_no_arg}"
  expect fail "'no-data = 0' in \\[${program}\\]: --no-data takes no value" \
    "${program}: value for an option without value, --strict-config" \
    "${bin}" --strict-config --defaults-file "${value_for_no_arg}"

  expect 0 '' "${program}: value starting with '-'" "${bin}" --defaults-file "${dash_value}"

  expect fail "Unknown option --not-an-option" "${program}: strict-config set in the defaults file" \
    "${bin}" --defaults-file "${strict_in_file}" --defaults-extra-file "${unknown_option}"
done

expect fail "'--no-data' in \\[mydumper\\] is not applied" "mydumper: value starting with '-', --strict-config" \
  "${mydumper_bin}" --strict-config --defaults-file "${dash_value}"
expect fail "'--skip-triggers' in \\[myloader\\] is not applied" "myloader: value starting with '-', --strict-config" \
  "${myloader_bin}" --strict-config --defaults-file "${dash_value}"

if [[ ${failures} -ne 0 ]]; then
  echo "${failures} check(s) failed" >&2
  exit 1
fi

echo "strict config regression passed"
