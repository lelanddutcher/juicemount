# shellcheck shell=bash
# Fail-closed atomic file, .env update, and snapshot helpers (Bash 3.2+).
# Source this file; it defines functions only and never alters caller traps.

jm_refuse_unsafe_target() { # <path>
  [ $# -eq 1 ] || return 1
  local path="$1" parent
  case "$path" in ''|*/|.|..|*/.|*/..) return 1 ;; esac
  parent="$(dirname -- "$path")" || return 1
  [ -d "$parent" ] && [ ! -L "$path" ] || return 1
  [ ! -e "$path" ] || [ -f "$path" ]
}

_jm_file_mode() { # <path>
  local m=""
  m="$(stat -c %a -- "$1" 2>/dev/null || stat -f %Lp -- "$1" 2>/dev/null || true)"
  [[ "$m" =~ ^[0-7]{3,4}$ ]] && printf '%s\n' "$m" || printf '0600\n'
}

jm_write_file_atomic() { # <dst> <mode> [src_file]
  [ $# -eq 2 ] || [ $# -eq 3 ] || return 1
  local dst="$1" mode="$2" src="${3:-}" dir tmp
  jm_refuse_unsafe_target "$dst" || return 1
  [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
  if [ $# -eq 3 ]; then
    [ -n "$src" ] && [ -r "$src" ] && [ ! -d "$src" ] || return 1
  fi
  dir="$(dirname -- "$dst")" || return 1
  tmp="$(umask 077 && mktemp "$dir/.jm-atomic.XXXXXX")" || return 1
  [ -f "$tmp" ] && [ ! -L "$tmp" ] || { rm -f -- "$tmp"; return 1; }
  if [ $# -eq 3 ]; then
    cat -- "$src" >"$tmp" || { rm -f -- "$tmp"; return 1; }
  else
    cat >"$tmp" || { rm -f -- "$tmp"; return 1; }
  fi
  chmod "$mode" -- "$tmp" || { rm -f -- "$tmp"; return 1; }
  jm_refuse_unsafe_target "$dst" || { rm -f -- "$tmp"; return 1; }
  mv -f -- "$tmp" "$dst" || { rm -f -- "$tmp"; return 1; }
}

jm_update_env_key_atomic() { # <env_file> <key> <value> [mode]
  [ $# -eq 3 ] || [ $# -eq 4 ] || return 1
  local env_file="$1" key="$2" val="$3" mode="" dir stage rc=0
  jm_refuse_unsafe_target "$env_file" || return 1
  [ -f "$env_file" ] && [ -r "$env_file" ] || return 1
  [[ "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || return 1
  case "$val" in *$'\n'*|*$'\r'*) return 1 ;; esac
  if [ $# -eq 4 ]; then
    mode="$4"; [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
  else
    mode="$(_jm_file_mode "$env_file")" || return 1
  fi
  dir="$(dirname -- "$env_file")" || return 1
  stage="$(umask 077 && mktemp "$dir/.jm-atomic.XXXXXX")" || return 1
  [ -f "$stage" ] && [ ! -L "$stage" ] || { rm -f -- "$stage"; return 1; }
  if ! (
    found=0
    while IFS= read -r line || [ -n "$line" ]; do
      case "$line" in
        "$key"=*) printf '%s=%s\n' "$key" "$val" || exit 1; found=1 ;;
        *) printf '%s\n' "$line" || exit 1 ;;
      esac
    done
    [ "$found" -eq 1 ] || printf '%s=%s\n' "$key" "$val" || exit 1
  ) <"$env_file" >"$stage"; then
    rm -f -- "$stage"
    return 1
  fi
  jm_write_file_atomic "$env_file" "$mode" "$stage" || rc=$?
  rm -f -- "$stage"
  return "$rc"
}

_jm_snap_norm() { # <snap_dir> <name> -> sets _JM_SD
  [ -n "$1" ] && [[ "$2" =~ ^[A-Za-z0-9._-]+$ ]] && [ "$2" != "." ] && [ "$2" != ".." ] || return 1
  _JM_SD="$1"
  while [ "${#_JM_SD}" -gt 1 ] && [ "${_JM_SD%/}" != "$_JM_SD" ]; do _JM_SD="${_JM_SD%/}"; done
}

jm_snapshot_was_absent() { # <snap_dir> <name>
  [ $# -eq 2 ] || return 1
  local _JM_SD=""
  _jm_snap_norm "$1" "$2" || return 1
  [ -d "$_JM_SD" ] && [ ! -L "$_JM_SD" ] && [ -f "$_JM_SD/$2.absent" ] && [ ! -L "$_JM_SD/$2.absent" ]
}

jm_snapshot_file() { # <snap_dir> <name> <target_path>
  [ $# -eq 3 ] || return 1
  local _JM_SD="" name="$2" target="$3" mode
  _jm_snap_norm "$1" "$name" || return 1
  case "$target" in ''|*/|.|..|*/.|*/..) return 1 ;; esac
  [ ! -L "$_JM_SD" ] || return 1
  if [ -e "$_JM_SD" ]; then [ -d "$_JM_SD" ] || return 1
  else (umask 077 && mkdir -p -- "$_JM_SD") || return 1; fi
  chmod 0700 -- "$_JM_SD" || return 1
  jm_refuse_unsafe_target "$_JM_SD/$name" && jm_refuse_unsafe_target "$_JM_SD/$name.mode" &&
    jm_refuse_unsafe_target "$_JM_SD/$name.absent" || return 1
  rm -f -- "$_JM_SD/$name" "$_JM_SD/$name.mode" "$_JM_SD/$name.absent" || return 1
  if [ ! -e "$target" ] && [ ! -L "$target" ]; then
    jm_write_file_atomic "$_JM_SD/$name.absent" 0600 </dev/null || return 1
    return 0
  fi
  [ ! -L "$target" ] && [ -f "$target" ] && [ -r "$target" ] || return 1
  mode="$(_jm_file_mode "$target")" || return 1
  cp -p -- "$target" "$_JM_SD/$name" && chmod 0600 -- "$_JM_SD/$name" || { rm -f -- "$_JM_SD/$name"; return 1; }
  printf '%s\n' "$mode" | jm_write_file_atomic "$_JM_SD/$name.mode" 0600 || {
    rm -f -- "$_JM_SD/$name" "$_JM_SD/$name.mode"; return 1;
  }
}

jm_restore_snapshot() { # <snap_dir> <name> <target_path>
  [ $# -eq 3 ] || return 1
  local _JM_SD="" name="$2" target="$3" mode=""
  _jm_snap_norm "$1" "$name" || return 1
  [ -d "$_JM_SD" ] && [ ! -L "$_JM_SD" ] || return 1
  case "$target" in ''|*/|.|..|*/.|*/..) return 1 ;; esac
  if jm_snapshot_was_absent "$_JM_SD" "$name"; then
    if [ ! -e "$target" ] && [ ! -L "$target" ]; then
      return 0
    fi
    jm_refuse_unsafe_target "$target" || return 1
    rm -f -- "$target" || return 1
    return 0
  fi
  [ -f "$_JM_SD/$name" ] && [ ! -L "$_JM_SD/$name" ] &&
    [ -f "$_JM_SD/$name.mode" ] && [ ! -L "$_JM_SD/$name.mode" ] || return 1
  IFS= read -r mode <"$_JM_SD/$name.mode" || [ -n "$mode" ] || return 1
  [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
  jm_write_file_atomic "$target" "$mode" "$_JM_SD/$name"
}
