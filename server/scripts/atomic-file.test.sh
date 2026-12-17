#!/usr/bin/env bash
# Offline adversarial tests for server/scripts/lib/atomic_file.sh.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=lib/atomic_file.sh
. "$HERE/lib/atomic_file.sh"

WORK="$(mktemp -d)"
trap 'chmod -R u+rwx "$WORK" 2>/dev/null || true; rm -rf "$WORK"' EXIT

pass=0
ok() { pass=$((pass + 1)); printf 'ok %d - %s\n' "$pass" "$1"; }
fail() { printf 'not ok - %s\n' "$1" >&2; exit 1; }

oct_mode() {
  stat -c %a -- "$1" 2>/dev/null || stat -f %Lp -- "$1"
}

# Run a command both directly (in a subshell with set -euo pipefail) and inside
# `if ! (...)` where bash disables `set -e`, requiring non-zero in both modes.
assert_fails_both() {
  local desc="$1"
  shift
  if (set -euo pipefail; "$@") >/dev/null 2>&1; then
    fail "$desc (expected failure directly)"
  fi
  if ! (
    set -euo pipefail
    if ! ("$@") >/dev/null 2>&1; then
      exit 0
    fi
    exit 1
  ); then
    fail "$desc (expected failure inside if ! (...))"
  fi
  if ! (
    set -euo pipefail
    if ! "$@" >/dev/null 2>&1; then
      exit 0
    fi
    exit 1
  ); then
    fail "$desc (expected failure inside direct if !)"
  fi
}

# 1. jm_refuse_unsafe_target: safe vs unsafe paths (including symlink parent).
mkdir -p "$WORK/realdir" "$WORK/existingdir"
ln -s "$WORK/realdir" "$WORK/linkdir"
printf 'x\n' > "$WORK/realdir/reg"
ln -s "$WORK/realdir/reg" "$WORK/realdir/sym"
ln -s "$WORK/realdir/nonexistent" "$WORK/realdir/dangling"

jm_refuse_unsafe_target "$WORK/realdir/newfile" || fail "new file in real dir allowed"
jm_refuse_unsafe_target "$WORK/realdir/reg" || fail "existing regular file allowed"
jm_refuse_unsafe_target "$WORK/linkdir/newfile" || fail "symlink parent dir allowed (macOS /var)"

assert_fails_both "empty target refused" jm_refuse_unsafe_target ""
assert_fails_both "trailing slash refused" jm_refuse_unsafe_target "$WORK/realdir/"
assert_fails_both "dot target refused" jm_refuse_unsafe_target "$WORK/realdir/."
assert_fails_both "dotdot target refused" jm_refuse_unsafe_target "$WORK/realdir/.."
assert_fails_both "missing parent refused" jm_refuse_unsafe_target "$WORK/missing/file"
assert_fails_both "symlink target refused" jm_refuse_unsafe_target "$WORK/realdir/sym"
assert_fails_both "dangling symlink target refused" jm_refuse_unsafe_target "$WORK/realdir/dangling"
assert_fails_both "directory target refused" jm_refuse_unsafe_target "$WORK/existingdir"
if command -v mkfifo >/dev/null 2>&1; then
  mkfifo "$WORK/realdir/pipe"
  assert_fails_both "FIFO target refused" jm_refuse_unsafe_target "$WORK/realdir/pipe"
fi
ok "jm_refuse_unsafe_target allows regular/new targets (even under symlink parent) and rejects unsafe ones in both modes"

# 2. jm_write_file_atomic: stdin, src_file, modes, refusals, trap/umask preservation.
printf 'hello\nworld\n' | jm_write_file_atomic "$WORK/realdir/w1" 0640 || fail "write from stdin"
[ "$(cat "$WORK/realdir/w1")" = $'hello\nworld' ] || fail "stdin content mismatch"
[ "$(oct_mode "$WORK/realdir/w1")" = "640" ] || fail "mode 0640 not applied"

printf 'from-src\n' > "$WORK/realdir/src"
jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/src" || fail "overwrite from src_file"
[ "$(cat "$WORK/realdir/w1")" = "from-src" ] || fail "src_file content mismatch"
[ "$(oct_mode "$WORK/realdir/w1")" = "600" ] || fail "mode 0600 not applied"

assert_fails_both "invalid mode refused" jm_write_file_atomic "$WORK/realdir/w1" 999 "$WORK/realdir/src"
assert_fails_both "non-octal mode refused" jm_write_file_atomic "$WORK/realdir/w1" abc "$WORK/realdir/src"
assert_fails_both "symlink write refused" jm_write_file_atomic "$WORK/realdir/sym" 0600 "$WORK/realdir/src"
assert_fails_both "directory write refused" jm_write_file_atomic "$WORK/existingdir" 0600 "$WORK/realdir/src"
assert_fails_both "missing src_file refused" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/nope"
assert_fails_both "directory src_file refused" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/existingdir"
[ "$(cat "$WORK/realdir/w1")" = "from-src" ] || fail "failed writes modified existing file"
[ -z "$(find "$WORK/realdir" -name '.jm-atomic.*')" ] || fail "leftover temp files after write refusals"

# Trap & umask preservation check.
trap_out="$(
  set -euo pipefail
  umask 022
  caller_exit=0
  trap 'printf "exit-ok\n"' EXIT
  trap 'printf "err-ran\n"' ERR
  jm_write_file_atomic "$WORK/realdir/traptest" 0600 "$WORK/realdir/src"
  if ! jm_write_file_atomic "$WORK/realdir/sym" 0600 "$WORK/realdir/src" 2>/dev/null; then
    :
  fi
  printf 'umask=%s\n' "$(umask)"
)"
[[ "$trap_out" == *"umask=0022"* && "$trap_out" == *"exit-ok"* ]] || fail "caller trap or umask clobbered: $trap_out"
ok "jm_write_file_atomic handles stdin/src, modes, refusals, and preserves caller traps/umask"

# 3. Read-only directory failure leaves original untouched with zero leftovers.
if [ "$(id -u)" != "0" ]; then
  mkdir -p "$WORK/rodir"
  printf 'KEEP=yes\n' > "$WORK/rodir/.env"
  chmod 0640 "$WORK/rodir/.env"
  chmod 0500 "$WORK/rodir"
  assert_fails_both "write into read-only dir fails" jm_write_file_atomic "$WORK/rodir/new" 0600 "$WORK/realdir/src"
  assert_fails_both "update env in read-only dir fails" jm_update_env_key_atomic "$WORK/rodir/.env" KEEP no
  chmod 0700 "$WORK/rodir"
  [ "$(cat "$WORK/rodir/.env")" = "KEEP=yes" ] || fail "original .env changed on rodir failure"
  [ "$(oct_mode "$WORK/rodir/.env")" = "640" ] || fail "original .env mode changed on rodir failure"
  [ -z "$(find "$WORK/rodir" -name '.jm-atomic.*')" ] || fail "leftover .jm-atomic.* in rodir"
  ok "read-only directory failures leave original file untouched and zero .jm-atomic.* leftovers"
else
  ok "# SKIP read-only directory test skipped under uid 0"
fi

# 4. jm_update_env_key_atomic: missing/unsafe env, injection, special chars, modes.
assert_fails_both "missing env file refused" jm_update_env_key_atomic "$WORK/realdir/missing.env" FOO bar
assert_fails_both "symlink env file refused" jm_update_env_key_atomic "$WORK/realdir/sym" FOO bar
assert_fails_both "directory env file refused" jm_update_env_key_atomic "$WORK/existingdir" FOO bar
assert_fails_both "invalid key 1FOO refused" jm_update_env_key_atomic "$WORK/realdir/w1" 1FOO bar
assert_fails_both "invalid key FOO-BAR refused" jm_update_env_key_atomic "$WORK/realdir/w1" FOO-BAR bar

ENVF="$WORK/realdir/test.env"
printf '# comment\nFOO_BAR=keep\nFOO=old\nLAST=no_nl' > "$ENVF"
chmod 0640 "$ENVF"

assert_fails_both "newline injection refused" jm_update_env_key_atomic "$ENVF" FOO $'evil\nINJECT=1'
assert_fails_both "CR injection refused" jm_update_env_key_atomic "$ENVF" FOO $'evil\rINJECT=1'
[ "$(cat "$ENVF")" = $'# comment\nFOO_BAR=keep\nFOO=old\nLAST=no_nl' ] || fail "env changed after injection refusal"

SPECIAL=$'a&b/c\\d$HOME* '\'' "'
jm_update_env_key_atomic "$ENVF" FOO "$SPECIAL" || fail "update existing key with special chars"
jm_update_env_key_atomic "$ENVF" NEW_KEY "$SPECIAL" || fail "append new key after line without trailing newline"
[ "$(oct_mode "$ENVF")" = "640" ] || fail "env mode 0640 not preserved (got $(oct_mode "$ENVF"))"

EXPECTED="$(printf '# comment\nFOO_BAR=keep\nFOO=%s\nLAST=no_nl\nNEW_KEY=%s\n' "$SPECIAL" "$SPECIAL"; printf X)"
ACTUAL="$(cat "$ENVF"; printf X)"
[ "$ACTUAL" = "$EXPECTED" ] || fail "env content mismatch: got [$ACTUAL] want [$EXPECTED]"

jm_update_env_key_atomic "$ENVF" FOO val2 0600 || fail "explicit mode override on env update"
[ "$(oct_mode "$ENVF")" = "600" ] || fail "explicit env mode 0600 not applied"
[ -z "$(find "$WORK/realdir" -name '.jm-atomic.*')" ] || fail "leftover .jm-atomic.* after env update"
ok "jm_update_env_key_atomic handles special chars literally, blocks injection, preserves/sets modes"

# 5. Snapshot & restore: existing file, absent file, path traversal & unsafe targets.
SNAP="$WORK/snap"
TARGET_EX="$WORK/realdir/snap_existing"
printf 'orig=%s\n' "$SPECIAL" > "$TARGET_EX"
chmod 0640 "$TARGET_EX"

assert_fails_both "snapshot traversal .. refused" jm_snapshot_file "$SNAP" ".." "$TARGET_EX"
assert_fails_both "snapshot traversal a/b refused" jm_snapshot_file "$SNAP" "a/b" "$TARGET_EX"
assert_fails_both "snapshot symlink target refused" jm_snapshot_file "$SNAP" "sym" "$WORK/realdir/sym"
assert_fails_both "snapshot dir target refused" jm_snapshot_file "$SNAP" "dir" "$WORK/existingdir"

jm_snapshot_file "$SNAP/" "existing.env" "$TARGET_EX" || fail "snapshot existing file"
[ "$(oct_mode "$SNAP")" = "700" ] || fail "snap dir not 0700"
[ "$(oct_mode "$SNAP/existing.env")" = "600" ] || fail "snap file not 0600"
[ "$(oct_mode "$SNAP/existing.env.mode")" = "600" ] || fail "snap mode file not 0600"
if jm_snapshot_was_absent "$SNAP" "existing.env"; then
  fail "existing file reported absent"
fi

printf 'mutated\n' > "$TARGET_EX"
chmod 0600 "$TARGET_EX"
jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX" || fail "restore existing file"
[ "$(cat "$TARGET_EX")" = "orig=$SPECIAL" ] || fail "restored existing content mismatch"
[ "$(oct_mode "$TARGET_EX")" = "640" ] || fail "restored existing mode 0640 mismatch"

rm -f "$TARGET_EX"
jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX" || fail "restore deleted file"
[ "$(cat "$TARGET_EX")" = "orig=$SPECIAL" ] && [ "$(oct_mode "$TARGET_EX")" = "640" ] || fail "restored deleted file mismatch"

TARGET_ABS="$WORK/realdir/snap_absent"
jm_snapshot_file "$SNAP" "absent.yml" "$TARGET_ABS" || fail "snapshot absent file"
jm_snapshot_was_absent "$SNAP" "absent.yml" || fail "absent file not reported absent"
[ -f "$SNAP/absent.yml.absent" ] && [ "$(oct_mode "$SNAP/absent.yml.absent")" = "600" ] || fail "absent sentinel missing or wrong mode"

jm_restore_snapshot "$SNAP" "absent.yml" "$TARGET_ABS" || fail "restore when still absent"
[ ! -e "$TARGET_ABS" ] || fail "absent target should not exist"

printf 'created during upgrade\n' > "$TARGET_ABS"
jm_restore_snapshot "$SNAP" "absent.yml" "$TARGET_ABS" || fail "restore removes newly created file"
[ ! -e "$TARGET_ABS" ] && [ ! -L "$TARGET_ABS" ] || fail "newly created file was not removed"

mkdir -p "$TARGET_ABS"
assert_fails_both "restore absent refuses if target became directory" jm_restore_snapshot "$SNAP" "absent.yml" "$TARGET_ABS"
[ -d "$TARGET_ABS" ] || fail "directory was removed when restore should have refused"
rmdir "$TARGET_ABS"

ln -s "$TARGET_EX" "$TARGET_ABS"
assert_fails_both "restore absent refuses if target became symlink" jm_restore_snapshot "$SNAP" "absent.yml" "$TARGET_ABS"
[ -L "$TARGET_ABS" ] || fail "symlink was removed when restore should have refused"
rm -f "$TARGET_ABS"

assert_fails_both "restore missing snapshot name refused" jm_restore_snapshot "$SNAP" "no_such_snap" "$TARGET_EX"
ok "jm_snapshot_file / jm_restore_snapshot / jm_snapshot_was_absent work for existing and absent files and fail closed"

echo "atomic-file tests: $pass passed"
