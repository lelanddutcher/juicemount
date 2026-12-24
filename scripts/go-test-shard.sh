#!/usr/bin/env bash
# Runs one part of a package's tests, so CI can run the parts side by side.
#
#   scripts/go-test-shard.sh ./nfs 1/3 -race -timeout=20m
#
# The tests are dealt out in turn from the test binary's own list, so each one
# runs in exactly one part and a new test needs no list to be kept up to date.
# go test only: benchmarks do not run.
set -euo pipefail

pkg=$1 part=${2%/*} parts=${2#*/}
shift 2
if ! [ "$part" -ge 1 ] || ! [ "$part" -le "$parts" ]; then
  echo "part $part of $parts does not exist" >&2
  exit 2
fi

all=$(go test "$@" -list '^(Test|Example|Fuzz)' "$pkg" | grep -E '^(Test|Example|Fuzz)')
mine=$(awk -v part="$part" -v parts="$parts" 'NR % parts == part % parts' <<<"$all")
[ -n "$mine" ] || { echo "part $part of $parts of $pkg has no tests" >&2; exit 1; }
echo "$pkg part $part of $parts: $(wc -l <<<"$mine") of $(wc -l <<<"$all") tests"

go test -count=1 "$@" -run "^($(paste -sd'|' <<<"$mine"))\$" "$pkg"
