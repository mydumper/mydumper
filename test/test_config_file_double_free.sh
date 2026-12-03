#!/bin/bash
# Issue #2302: a bad value in a config file given by a relative path crashed
# with "free(): double free detected in tcache 2". The startup code freed the
# path string that the command line parse had allocated, then GLib freed it
# again when it reverted the failed config file parse.
#
# Whether glibc notices the double free depends on the heap layout, which
# depends on the path length, so the test tries many lengths. Each run must
# fail cleanly: exit code 1 and the "option parsing failed" message, never
# an abort.
set -uo pipefail

mydumper_bin="$(realpath "${1:-./mydumper}")"
myloader_bin="$(realpath "${2:-./myloader}")"

workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT
cd "$workdir"

failures=0

check() {
  local bin="$1" option="$2" path="$3" expected="$4"
  local output rc
  output="$("$bin" "$option=$path" --help 2>&1 >/dev/null)"
  rc=$?
  if [ "$rc" -ne 1 ] || ! grep -q -- "$expected" <<<"$output"; then
    echo "FAIL: $(basename "$bin") $option=$path: exit code $rc" >&2
    echo "$output" | tail -3 >&2
    failures=$((failures + 1))
  fi
}

for len in 1 2 4 8 16 24 32 48 64 80 96 112 128 160 200; do
  dir="$(printf 'd%.0s' $(seq "$len"))"
  mkdir -p "$dir"
  for tool in mydumper myloader; do
    printf '[%s]\nthreads=abc\n' "$tool" >"$dir/$tool-threads.cnf"
  done
  printf '[mydumper]\nstream=ENO_STREAM_AND_NO_DELETE\n' >"$dir/mydumper-stream.cnf"

  for option in --defaults-extra-file --defaults-file; do
    check "$mydumper_bin" "$option" "$dir/mydumper-stream.cnf" \
      "Invalid value 'ENO_STREAM_AND_NO_DELETE' for --stream"
    check "$mydumper_bin" "$option" "$dir/mydumper-threads.cnf" "option parsing failed"
    check "$myloader_bin" "$option" "$dir/myloader-threads.cnf" "option parsing failed"
    # The absolute path never took the faulty branch; keep it covered.
    check "$mydumper_bin" "$option" "$workdir/$dir/mydumper-threads.cnf" "option parsing failed"
  done
done

if [ "$failures" -ne 0 ]; then
  echo "config file double free regression: $failures failure(s)" >&2
  exit 1
fi
echo "config file double free regression passed"
