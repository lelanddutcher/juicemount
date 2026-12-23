#!/usr/bin/env bash
# Build a private Bash for Linux keyd tests. Bash 5.2.21 has an upstream
# trap/command-substitution parser defect: a trapped signal that arrives
# while it parses a $(...) at expansion time can be consumed without its
# trap running. keyd.sh runs no command substitution under its stop trap,
# so it no longer depends on this Bash; 5.3 is kept to test a current one.
set -euo pipefail

: "${RUNNER_TEMP:?RUNNER_TEMP must be set by GitHub Actions}"
: "${GITHUB_ENV:?GITHUB_ENV must be set by GitHub Actions}"

version=5.3
expected_sha256=0d5cd86965f869a26cf64f4b71be7b96f90a3ba8b3d74e27e8e9d9d5550f31ba
cache_dir="${JM_CI_BASH_CACHE_DIR:-}"

check_version() {
  local bin="$1"
  local ver
  ver="$("$bin" --version)"
  ver="${ver%%$'\n'*}"
  case "$ver" in
    'GNU bash, version 5.3.0('*')-release '*)
      printf '%s\n' "$ver"
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

if [ -n "$cache_dir" ]; then
  if [ -L "$cache_dir" ]; then
    printf 'ERROR: JM_CI_BASH_CACHE_DIR must not be a symlink: %s\n' "$cache_dir" >&2
    exit 1
  fi
  if [ -d "$cache_dir" ]; then
    chmod 700 "$cache_dir"
    cached_binary="${cache_dir}/bash-${version}"
    if [ -f "$cached_binary" ] && [ ! -L "$cached_binary" ] && [ -x "$cached_binary" ]; then
      if selected_version="$(check_version "$cached_binary" 2>/dev/null)"; then
        printf 'JM_TEST_KEYD_BASH=%s\n' "$cached_binary" >> "$GITHUB_ENV"
        printf 'keyd tests use cached %s at %s\n' "$selected_version" "$cached_binary"
        exit 0
      fi
      printf 'cached private Bash at %s failed version check; rebuilding\n' "$cached_binary" >&2
    fi
  fi
fi

work="$(mktemp -d "${RUNNER_TEMP}/jm-ci-bash-5.3.XXXXXXXX")"
chmod 700 "$work"
archive="$work/bash-${version}.tar.gz"

# Two sources: one that is down must not make a run red. The checksum decides.
fetched=''
for source in https://ftp.gnu.org/gnu/bash https://mirrors.kernel.org/gnu/bash; do
  if curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    --retry 2 --retry-all-errors --retry-delay 3 --connect-timeout 15 \
    --max-time 120 "$source/bash-${version}.tar.gz" --output "$archive" &&
    printf '%s  %s\n' "$expected_sha256" "$archive" | sha256sum --check --status; then
    fetched="$source"
    break
  fi
  printf 'no usable Bash %s from %s\n' "$version" "$source" >&2
done
[ -n "$fetched" ] || exit 1
tar -xzf "$archive" -C "$work"
rm -f "$archive"

source_dir="$work/bash-${version}"
(
  cd "$source_dir"
  ./configure --without-bash-malloc --disable-readline --disable-nls
  make -j2
)

binary="$source_dir/bash"
test -x "$binary"
if ! selected_version="$(check_version "$binary")"; then
  actual="$("$binary" --version | head -n 1 || true)"
  printf 'unexpected private Bash version: %s\n' "$actual" >&2
  exit 1
fi

if [ -n "$cache_dir" ]; then
  mkdir -p "$cache_dir"
  chmod 700 "$cache_dir"
  tmp_cached="$(mktemp "${cache_dir}/bash-${version}.XXXXXXXX")"
  cp "$binary" "$tmp_cached"
  chmod 755 "$tmp_cached"
  mv -f "$tmp_cached" "${cache_dir}/bash-${version}"
  binary="${cache_dir}/bash-${version}"
  rm -rf "$work"
fi

printf 'JM_TEST_KEYD_BASH=%s\n' "$binary" >> "$GITHUB_ENV"
printf 'keyd tests use %s at %s\n' "$selected_version" "$binary"
