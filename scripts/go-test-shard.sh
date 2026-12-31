#!/usr/bin/env bash
# Runs one part of a package's tests, so CI can run the parts side by side.
#
#   scripts/go-test-shard.sh ./nfs 1/3 -race -timeout=20m
#
# Discovered tests are partitioned deterministically with Longest-Processing-
# Time-First (LPT) bin-packing (scripts/shard_tests.py) using
# scripts/nfs-test-weights.json when available for ./nfs, falling back to a
# uniform default weight for unknown tests or other packages. Each test runs in
# exactly one part and a new test needs no list to be kept up to date.
# go test only: benchmarks do not run.
set -euo pipefail

pkg=$1 part=${2%/*} parts=${2#*/}
shift 2
if ! [ "$part" -ge 1 ] || ! [ "$part" -le "$parts" ]; then
  echo "part $part of $parts does not exist" >&2
  exit 2
fi

script_dir=$(cd "$(dirname "$0")" && pwd)
weights_args=()
if [ -n "${JM_TEST_SHARD_WEIGHTS:-}" ]; then
  if [ -f "$JM_TEST_SHARD_WEIGHTS" ]; then
    weights_args=(--weights "$JM_TEST_SHARD_WEIGHTS")
  fi
else
  case "$pkg" in
    ./nfs|nfs|*/nfs)
      if [ -f "$script_dir/nfs-test-weights.json" ]; then
        weights_args=(--weights "$script_dir/nfs-test-weights.json")
      fi
      ;;
  esac
fi

all=$(go test "$@" -list '^(Test|Example|Fuzz)' "$pkg" | grep -E '^(Test|Example|Fuzz)')
stats_file=$(mktemp)
log=$(mktemp)
trap 'rm -f "$log" "$stats_file"' EXIT

mine=$(python3 "$script_dir/shard_tests.py" \
  --part "$part" --parts "$parts" \
  "${weights_args[@]}" \
  --stats-file "$stats_file" <<<"$all")
[ -n "$mine" ] || { echo "part $part of $parts of $pkg has no tests" >&2; exit 1; }
stats=$(cat "$stats_file")
echo "$pkg part $part of $parts: $(wc -l <<<"$mine" | tr -d ' ') of $(wc -l <<<"$all" | tr -d ' ') tests ($stats)"

status=0
# "-": BSD paste (macOS) reads no standard input without it, and the pattern would be empty.
pattern=$(paste -sd'|' - <<<"$mine")
[ -n "$pattern" ] || { echo "part $part of $parts of $pkg: no pattern" >&2; exit 1; }
go test -count=1 -json "$@" -run "^($pattern)\$" "$pkg" >"$log" || status=$?
# Everything that failed says, and what costs the time.
python3 - "$log" <<'PY'
import collections, json, sys
said, took, passed = collections.defaultdict(list), {}, set()
for line in open(sys.argv[1], errors="replace"):
    try:
        e = json.loads(line)
    except ValueError:
        print(line, end="")
        continue
    name = e.get("Test", "")
    if e.get("Action") in ("output", "build-output"):
        said[name].append(e.get("Output", ""))
    elif e.get("Action") in ("pass", "skip"):
        passed.add(name)
    if e.get("Action") in ("pass", "fail", "skip") and name and "/" not in name:
        took[name] = e.get("Elapsed", 0)
# Also of a test that a time-out ended: it neither passes nor fails.
for name in [n for n in said if n and n not in passed] + [""]:
    print("".join(said[name][-3000:]), end="")
ran = [n for n in took if "/" not in n]
print(f"ran {len(ran)} tests")
if not ran:
    print("no test ran: the part proves nothing")
    sys.exit(1)
print("slowest:")
for name in sorted(took, key=took.get, reverse=True)[:15]:
    print(f"  {took[name]:7.1f} s  {name}")
PY
exit "$status"
