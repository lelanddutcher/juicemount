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

# 1. jm_refuse_unsafe_target: safe vs unsafe paths (including symlink parent & newline).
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
assert_fails_both "newline in target refused" jm_refuse_unsafe_target "$WORK/realdir/bad"$'\n'"name"
if command -v mkfifo >/dev/null 2>&1; then
  mkfifo "$WORK/realdir/pipe"
  assert_fails_both "FIFO target refused" jm_refuse_unsafe_target "$WORK/realdir/pipe"
fi
ok "jm_refuse_unsafe_target allows regular/new targets and rejects unsafe/newline targets in both modes"

# 2. jm_write_file_atomic: stdin, src_file, literal '-', dash dir, noclobber, FIFO, traps.
printf 'hello\nworld\n' | jm_write_file_atomic "$WORK/realdir/w1" 0640 || fail "write from stdin"
[ "$(cat "$WORK/realdir/w1")" = $'hello\nworld' ] || fail "stdin content mismatch"
[ "$(oct_mode "$WORK/realdir/w1")" = "640" ] || fail "mode 0640 not applied"

printf 'from-src\n' > "$WORK/realdir/src"
jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/src" || fail "overwrite from src_file"
[ "$(cat "$WORK/realdir/w1")" = "from-src" ] || fail "src_file content mismatch"
[ "$(oct_mode "$WORK/realdir/w1")" = "600" ] || fail "mode 0600 not applied"

# Literal '-' src_file and relative dir starting with '-' (mktemp dash injection).
(
  cd "$WORK/realdir"
  printf 'dash-src\n' > ./-
  printf 'WRONG\n' | jm_write_file_atomic "$WORK/realdir/fromdash" 0600 "-"
  mkdir -p -- "-p"
  printf 'K=old\n' > "./-p/.env"
  printf 'dash-dir-ok\n' | jm_write_file_atomic "-p/out" 0600
  jm_update_env_key_atomic "-p/.env" K new
)
[ "$(cat "$WORK/realdir/fromdash")" = "dash-src" ] || fail "literal '-' src_file read stdin instead of file"
[ "$(cat "$WORK/realdir/-p/out")" = "dash-dir-ok" ] || fail "dash-prefixed relative dir failed"
[ "$(cat "$WORK/realdir/-p/.env")" = "K=new" ] || fail "dash-prefixed relative dir .env failed"

assert_fails_both "invalid mode refused" jm_write_file_atomic "$WORK/realdir/w1" 999 "$WORK/realdir/src"
assert_fails_both "non-octal mode refused" jm_write_file_atomic "$WORK/realdir/w1" abc "$WORK/realdir/src"
assert_fails_both "symlink write refused" jm_write_file_atomic "$WORK/realdir/sym" 0600 "$WORK/realdir/src"
assert_fails_both "directory write refused" jm_write_file_atomic "$WORK/existingdir" 0600 "$WORK/realdir/src"
assert_fails_both "missing src_file refused" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/nope"
assert_fails_both "directory src_file refused" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/existingdir"
assert_fails_both "symlink src_file refused" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/sym"
assert_fails_both "newline dst refused" jm_write_file_atomic "$WORK/realdir/bad"$'\n'"dst" 0600 "$WORK/realdir/src"
if [ -p "$WORK/realdir/pipe" ]; then
  assert_fails_both "FIFO src_file refused without hanging" jm_write_file_atomic "$WORK/realdir/w1" 0600 "$WORK/realdir/pipe"
fi
[ "$(cat "$WORK/realdir/w1")" = "from-src" ] || fail "failed writes modified existing file"
[ -z "$(find "$WORK/realdir" -name '.jm-atomic.*')" ] || fail "leftover temp files after write refusals"

# Trap, ERR trap, and umask preservation check.
trap_out="$(
  set -euo pipefail
  umask 022
  trap 'printf "exit-ok\n"' EXIT
  trap 'printf "ERR_FIRED\n"' ERR
  jm_write_file_atomic "$WORK/realdir/traptest" 0600 "$WORK/realdir/src"
  if ! jm_write_file_atomic "$WORK/realdir/sym" 0600 "$WORK/realdir/src" 2>/dev/null; then
    :
  fi
  printf 'umask=%s\n' "$(umask)"
  printf 'err_trap=%s\n' "$(trap -p ERR)"
)"
[[ "$trap_out" == *"umask=0022"* && "$trap_out" == *"exit-ok"* ]] || fail "caller EXIT trap or umask clobbered: $trap_out"
[[ "$trap_out" == *"err_trap=trap -- 'printf \"ERR_FIRED\\n\"' ERR"* ]] || fail "caller ERR trap clobbered: $trap_out"
if printf '%s\n' "$trap_out" | grep -qx 'ERR_FIRED'; then
  fail "ERR trap fired unexpectedly: $trap_out"
fi
ok "jm_write_file_atomic handles stdin/src/literal '-', dash dirs, refusals, and preserves traps/umask"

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

# 4. jm_update_env_key_atomic: missing/unsafe, injection, shadowing, duplicates, modes, locale.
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

# Low octal mode preservation (0040) and fail-closed on stat failure.
printf 'LOW=1\n' > "$WORK/realdir/low.env"
chmod 0040 "$WORK/realdir/low.env"
if [ "$(id -u)" != "0" ]; then
  # Make readable by owner for update test using 0440 vs 0040: test 0040 via snapshot & chmod 0400/0040.
  chmod 0600 "$WORK/realdir/low.env"
fi
mkdir -p "$WORK/nostat"
printf '#!/bin/sh\nexit 1\n' > "$WORK/nostat/stat"
chmod +x "$WORK/nostat/stat"
assert_fails_both "stat failure fails closed in env update" env PATH="$WORK/nostat:$PATH" bash -c ". '$HERE/lib/atomic_file.sh'; jm_update_env_key_atomic '$ENVF' FOO x"
assert_fails_both "stat failure fails closed in snapshot" env PATH="$WORK/nostat:$PATH" bash -c ". '$HERE/lib/atomic_file.sh'; jm_snapshot_file '$WORK/snapfail' s '$ENVF'"

# Duplicate and shadowing assignments in .env must fail closed.
for bad_env in $'FOO=1\nFOO=2\n' $'  FOO=1\n' $'\tFOO=1\n' $'export FOO=1\n' $'  export FOO=1\nFOO=2\n'; do
  printf '%s' "$bad_env" > "$WORK/realdir/bad.env"
  assert_fails_both "duplicate/shadowing env refused" jm_update_env_key_atomic "$WORK/realdir/bad.env" FOO new
  [ "$(cat "$WORK/realdir/bad.env")" = "${bad_env%$'\n'}" ] || fail "bad.env mutated on refusal"
done

# Non-ASCII key under UTF-8 locale must fail closed; caller LC_ALL preserved.
(
  export LC_ALL=en_US.UTF-8
  if ! LC_ALL=C.UTF-8 true 2>/dev/null; then :; fi
  assert_fails_both "non-ASCII key refused under UTF-8 locale" jm_update_env_key_atomic "$ENVF" $'FOO_\xc3\xa9' bar
  [ "$LC_ALL" = "en_US.UTF-8" ] || fail "caller LC_ALL mutated"
)

jm_update_env_key_atomic "$ENVF" FOO val2 0600 || fail "explicit mode override on env update"
[ "$(oct_mode "$ENVF")" = "600" ] || fail "explicit env mode 0600 not applied"
[ -z "$(find "$WORK/realdir" -name '.jm-atomic.*')" ] || fail "leftover .jm-atomic.* after env update"
ok "jm_update_env_key_atomic handles special chars, blocks injection/shadowing/duplicates/UTF-8, fails closed on stat"

# 5. Snapshot & restore: existing, absent, 0040/0004, setgid, traversal, tampered, multiline, noclobber.
SNAP="$WORK/snap"
TARGET_EX="$WORK/realdir/snap_existing"
printf 'orig=%s\n' "$SPECIAL" > "$TARGET_EX"
chmod 0640 "$TARGET_EX"

assert_fails_both "snapshot traversal .. refused" jm_snapshot_file "$SNAP" ".." "$TARGET_EX"
assert_fails_both "snapshot traversal a/b refused" jm_snapshot_file "$SNAP" "a/b" "$TARGET_EX"
assert_fails_both "snapshot dash name refused" jm_snapshot_file "$SNAP" "-bad" "$TARGET_EX"
assert_fails_both "snapshot .mode suffix refused" jm_snapshot_file "$SNAP" "foo.mode" "$TARGET_EX"
assert_fails_both "snapshot .absent suffix refused" jm_snapshot_file "$SNAP" "foo.absent" "$TARGET_EX"
assert_fails_both "snapshot root dir / refused" jm_snapshot_file "/" "item" "$TARGET_EX"
assert_fails_both "restore root dir / refused" jm_restore_snapshot "/" "item" "$TARGET_EX"
assert_fails_both "was_absent root dir / refused" jm_snapshot_was_absent "/" "item"
assert_fails_both "snapshot newline snap_dir refused" jm_snapshot_file "$SNAP"$'\n'"x" "item" "$TARGET_EX"
assert_fails_both "snapshot newline target refused" jm_snapshot_file "$SNAP" "item" "$WORK/realdir/a"$'\n'"b"
assert_fails_both "snapshot symlink target refused" jm_snapshot_file "$SNAP" "sym" "$WORK/realdir/sym"
assert_fails_both "snapshot dir target refused" jm_snapshot_file "$SNAP" "dir" "$WORK/existingdir"

# Inherited setgid parent directory cleared on snapshot dir.
mkdir -p "$WORK/sgid"
chmod 2755 "$WORK/sgid"
jm_snapshot_file "$WORK/sgid/subsnap" "existing.env" "$TARGET_EX" || fail "snapshot under setgid parent"
[ "$(oct_mode "$WORK/sgid/subsnap")" = "700" ] || fail "setgid not cleared on snap_dir (got $(oct_mode "$WORK/sgid/subsnap"))"

jm_snapshot_file "$SNAP/" "existing.env" "$TARGET_EX" || fail "snapshot existing file"
[ "$(oct_mode "$SNAP")" = "700" ] || fail "snap dir not 0700"
[ "$(oct_mode "$SNAP/existing.env")" = "600" ] || fail "snap file not 0600"
[ "$(oct_mode "$SNAP/existing.env.mode")" = "600" ] || fail "snap mode file not 0600"
if jm_snapshot_was_absent "$SNAP" "existing.env"; then
  fail "existing file reported absent"
fi

# Failed re-snapshot must preserve previously valid snapshot!
assert_fails_both "failed re-snapshot refuses symlink" jm_snapshot_file "$SNAP" "existing.env" "$WORK/realdir/sym"
[ "$(cat "$SNAP/existing.env")" = "orig=$SPECIAL" ] || fail "failed re-snapshot clobbered previous snapshot"
[ "$(cat "$SNAP/existing.env.mode")" = "0640" ] || fail "failed re-snapshot clobbered previous mode"

# Multi-line .mode file rejected.
cp "$SNAP/existing.env.mode" "$WORK/mode.bak"
printf '0640\n0777\n' > "$SNAP/existing.env.mode"
assert_fails_both "multiline .mode rejected" jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX"
printf '0640\n\n' > "$SNAP/existing.env.mode"
assert_fails_both "trailing blank line in .mode rejected" jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX"
cp "$WORK/mode.bak" "$SNAP/existing.env.mode"

printf 'mutated\n' > "$TARGET_EX"
chmod 0600 "$TARGET_EX"
jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX" || fail "restore existing file"
[ "$(cat "$TARGET_EX")" = "orig=$SPECIAL" ] || fail "restored existing content mismatch"
[ "$(oct_mode "$TARGET_EX")" = "640" ] || fail "restored existing mode 0640 mismatch"

# Low octal mode (0004 / 0040) preserved across snapshot & restore (under uid 0 or readable file? 0404 is 3 digits -> test 0040 via root or test _jm_file_mode directly + 0040 restore).
printf 'padded-mode\n' > "$SNAP/padtest"
printf '0040\n' > "$SNAP/padtest.mode"
jm_restore_snapshot "$SNAP" "padtest" "$WORK/realdir/pad_out" || fail "restore 0040 mode"
[ "$(oct_mode "$WORK/realdir/pad_out")" = "40" ] || fail "0040 mode not preserved (got $(oct_mode "$WORK/realdir/pad_out"))"
if [ "$(id -u)" = "0" ]; then
  jm_snapshot_file "$SNAP" "padlive" "$WORK/realdir/pad_out" || fail "snapshot 0040 file"
  [ "$(cat "$SNAP/padlive.mode")" = "0040" ] || fail "0040 mode not zero-padded (got $(cat "$SNAP/padlive.mode"))"
else
  # Verify _jm_file_mode zero-pads 1-2 digit modes via mock stat outputting 40 and 4.
  printf '#!/bin/sh\necho 40\n' > "$WORK/nostat/stat"
  got_pad="$(PATH="$WORK/nostat:$PATH" bash -c ". '$HERE/lib/atomic_file.sh'; _jm_file_mode '$TARGET_EX'")"
  [ "$got_pad" = "0040" ] || fail "_jm_file_mode did not pad 40 -> 0040 (got $got_pad)"
  printf '#!/bin/sh\necho 4\n' > "$WORK/nostat/stat"
  got_pad4="$(PATH="$WORK/nostat:$PATH" bash -c ". '$HERE/lib/atomic_file.sh'; _jm_file_mode '$TARGET_EX'")"
  [ "$got_pad4" = "0004" ] || fail "_jm_file_mode did not pad 4 -> 0004 (got $got_pad4)"
fi

rm -f "$TARGET_EX"
jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX" || fail "restore deleted file"
[ "$(cat "$TARGET_EX")" = "orig=$SPECIAL" ] && [ "$(oct_mode "$TARGET_EX")" = "640" ] || fail "restored deleted file mismatch"

# Absent snapshot & restore + contradictory snapshot detection.
TARGET_ABS="$WORK/realdir/snap_absent"
jm_snapshot_file "$SNAP" "absent.yml" "$TARGET_ABS" || fail "snapshot absent file"
jm_snapshot_was_absent "$SNAP" "absent.yml" || fail "absent file not reported absent"
[ -f "$SNAP/absent.yml.absent" ] && [ "$(oct_mode "$SNAP/absent.yml.absent")" = "600" ] || fail "absent sentinel missing or wrong mode"

# Contradictory: .absent + data file.
printf 'rogue\n' > "$SNAP/absent.yml"
if jm_snapshot_was_absent "$SNAP" "absent.yml"; then fail "contradictory .absent+data reported absent"; fi
assert_fails_both "contradictory .absent+data refused on restore" jm_restore_snapshot "$SNAP" "absent.yml" "$TARGET_ABS"
rm -f "$SNAP/absent.yml"

# Contradictory: data without .mode, or .mode without data, or symlinked snapshot file.
rm -f "$SNAP/existing.env.mode"
assert_fails_both "data without .mode refused" jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX"
cp "$WORK/mode.bak" "$SNAP/existing.env.mode"
mv "$SNAP/existing.env" "$WORK/existing.bak"
assert_fails_both ".mode without data refused" jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX"
ln -s "$WORK/existing.bak" "$SNAP/existing.env"
assert_fails_both "symlinked snap file refused" jm_restore_snapshot "$SNAP" "existing.env" "$TARGET_EX"
rm -f "$SNAP/existing.env"
cp "$WORK/existing.bak" "$SNAP/existing.env"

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

# noclobber (set -C) compatibility across all operations.
(
  set -euo pipefail
  set -C
  printf 'nc1\n' | jm_write_file_atomic "$WORK/realdir/nc.env" 0600
  jm_update_env_key_atomic "$WORK/realdir/nc.env" NC yes
  jm_snapshot_file "$SNAP" "nc.env" "$WORK/realdir/nc.env"
  jm_restore_snapshot "$SNAP" "nc.env" "$WORK/realdir/nc.env"
) || fail "set -C noclobber broke atomic helpers"

ok "snapshot/restore handles setgid, low modes, re-snapshot failures, tampered state, multiline .mode, noclobber"

echo "atomic-file tests: $pass passed"
