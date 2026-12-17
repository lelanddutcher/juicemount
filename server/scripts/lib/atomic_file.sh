# shellcheck shell=bash
# Fail-closed atomic file, .env update, and snapshot helpers (Bash 3.2+).
# Source this file; it defines functions only and never alters caller traps.

jm_refuse_unsafe_target() { # <path>
  [ $# -eq 1 ] || return 1
  local path="$1" parent
  case "$path" in ''|*$'\n'*|*/|.|..|*/.|*/..) return 1 ;; esac
  parent="$(dirname -- "$path")" || return 1
  [ -d "$parent" ] && [ ! -L "$path" ] || return 1
  [ ! -e "$path" ] || [ -f "$path" ]
}

_jm_file_mode() { # <path>
  local LC_ALL=C m=""
  m="$(stat -c %a -- "$1" 2>/dev/null || stat -f %Lp -- "$1" 2>/dev/null)" || return 1
  [[ "$m" =~ ^[0-7]{1,4}$ ]] || return 1
  while [ "${#m}" -lt 4 ]; do m="0$m"; done
  printf '%s\n' "$m"
}

_jm_mktemp_in() { # <dir>
  local dir="$1" tmp
  case "$dir" in -*) dir="./$dir" ;; esac
  tmp="$(umask 077 && mktemp "$dir/.jm-atomic.XXXXXX")" || return 1
  [ -f "$tmp" ] && [ ! -L "$tmp" ] || { rm -f -- "$tmp"; return 1; }
  printf '%s\n' "$tmp"
}

jm_write_file_atomic() { # <dst> <mode> [src_file]
  [ $# -eq 2 ] || [ $# -eq 3 ] || return 1
  local LC_ALL=C dst="$1" mode="$2" src="${3:-}" dir tmp
  jm_refuse_unsafe_target "$dst" || return 1
  [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
  if [ $# -eq 3 ]; then
    [ -n "$src" ] && [ -f "$src" ] && [ ! -L "$src" ] && [ -r "$src" ] || return 1
  fi
  dir="$(dirname -- "$dst")" || return 1
  tmp="$(_jm_mktemp_in "$dir")" || return 1
  if [ $# -eq 3 ]; then
    cat <"$src" >|"$tmp" || { rm -f -- "$tmp"; return 1; }
  else
    cat >|"$tmp" || { rm -f -- "$tmp"; return 1; }
  fi
  chmod "$mode" -- "$tmp" || { rm -f -- "$tmp"; return 1; }
  jm_refuse_unsafe_target "$dst" || { rm -f -- "$tmp"; return 1; }
  mv -f -- "$tmp" "$dst" || { rm -f -- "$tmp"; return 1; }
}

jm_update_env_key_atomic() { # <env_file> <key> <value> [mode]
  [ $# -eq 3 ] || [ $# -eq 4 ] || return 1
  local LC_ALL=C env_file="$1" key="$2" val="$3" mode="" dir stage rc=0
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
  stage="$(_jm_mktemp_in "$dir")" || return 1
  if ! (
    found=0
    re_indent="^[[:space:]]+${key}="
    re_export="^[[:space:]]*export[[:space:]]+${key}="
    while IFS= read -r line || [ -n "$line" ]; do
      if [[ "$line" =~ $re_indent ]] || [[ "$line" =~ $re_export ]]; then
        exit 1
      fi
      case "$line" in
        "$key"=*)
          [ "$found" -eq 0 ] || exit 1
          printf '%s=%s\n' "$key" "$val" || exit 1
          found=1
          ;;
        *) printf '%s\n' "$line" || exit 1 ;;
      esac
    done
    [ "$found" -eq 1 ] || printf '%s=%s\n' "$key" "$val" || exit 1
  ) <"$env_file" >|"$stage"; then
    rm -f -- "$stage"
    return 1
  fi
  jm_write_file_atomic "$env_file" "$mode" "$stage" || rc=$?
  rm -f -- "$stage"
  return "$rc"
}

_jm_snap_norm() { # <snap_dir> <name> -> sets _JM_SD
  local LC_ALL=C
  case "$1" in ''|*$'\n'*) return 1 ;; esac
  [[ "$2" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || return 1
  case "$2" in *.mode|*.absent|.jm-atomic.*) return 1 ;; esac
  _JM_SD="$1"
  while [ "${#_JM_SD}" -gt 1 ] && [ "${_JM_SD%/}" != "$_JM_SD" ]; do _JM_SD="${_JM_SD%/}"; done
  [ "$_JM_SD" != "/" ]
}

_jm_snap_state() { # <clean_snap_dir> <name> -> 0=absent, 2=present, 1=missing/tampered
  local f="$1/$2" m="$1/$2.mode" a="$1/$2.absent" p hf=0 hm=0 ha=0
  for p in "$f" "$m" "$a"; do
    [ ! -L "$p" ] || return 1
    [ ! -e "$p" ] || [ -f "$p" ] || return 1
  done
  [ -f "$f" ] && hf=1
  [ -f "$m" ] && hm=1
  [ -f "$a" ] && ha=1
  if [ "$ha" -eq 1 ] && [ "$hf" -eq 0 ] && [ "$hm" -eq 0 ]; then return 0; fi
  if [ "$ha" -eq 0 ] && [ "$hf" -eq 1 ] && [ "$hm" -eq 1 ]; then return 2; fi
  return 1
}

jm_snapshot_was_absent() { # <snap_dir> <name>
  [ $# -eq 2 ] || return 1
  local _JM_SD="" st=0
  _jm_snap_norm "$1" "$2" || return 1
  [ -d "$_JM_SD" ] && [ ! -L "$_JM_SD" ] || return 1
  _jm_snap_state "$_JM_SD" "$2" || st=$?
  [ "$st" -eq 0 ]
}

jm_snapshot_file() { # <snap_dir> <name> <target_path>
  [ $# -eq 3 ] || return 1
  local _JM_SD="" name="$2" target="$3" absent=0 mode=""
  _jm_snap_norm "$1" "$name" || return 1
  case "$target" in ''|*$'\n'*|*/|.|..|*/.|*/..) return 1 ;; esac
  if [ ! -e "$target" ] && [ ! -L "$target" ]; then
    absent=1
  else
    [ ! -L "$target" ] && [ -f "$target" ] && [ -r "$target" ] || return 1
    mode="$(_jm_file_mode "$target")" || return 1
  fi
  [ ! -L "$_JM_SD" ] || return 1
  if [ -e "$_JM_SD" ]; then [ -d "$_JM_SD" ] || return 1
  else (umask 077 && mkdir -p -- "$_JM_SD") || return 1; fi
  chmod u=rwx,go=,u-s,g-s,o-t -- "$_JM_SD" || return 1
  jm_refuse_unsafe_target "$_JM_SD/$name" && jm_refuse_unsafe_target "$_JM_SD/$name.mode" &&
    jm_refuse_unsafe_target "$_JM_SD/$name.absent" || return 1
  if [ "$absent" -eq 1 ]; then
    jm_write_file_atomic "$_JM_SD/$name.absent" 0600 </dev/null || return 1
    rm -f -- "$_JM_SD/$name" "$_JM_SD/$name.mode" || return 1
    return 0
  fi
  jm_write_file_atomic "$_JM_SD/$name" 0600 "$target" || return 1
  printf '%s\n' "$mode" | jm_write_file_atomic "$_JM_SD/$name.mode" 0600 || return 1
  rm -f -- "$_JM_SD/$name.absent" || return 1
}

jm_restore_snapshot() { # <snap_dir> <name> <target_path>
  [ $# -eq 3 ] || return 1
  local LC_ALL=C _JM_SD="" name="$2" target="$3" mode="" extra="" st=0
  _jm_snap_norm "$1" "$name" || return 1
  [ -d "$_JM_SD" ] && [ ! -L "$_JM_SD" ] || return 1
  case "$target" in ''|*$'\n'*|*/|.|..|*/.|*/..) return 1 ;; esac
  _jm_snap_state "$_JM_SD" "$name" || st=$?
  case "$st" in
    0)
      if [ ! -e "$target" ] && [ ! -L "$target" ]; then return 0; fi
      jm_refuse_unsafe_target "$target" && rm -f -- "$target" || return 1
      return 0
      ;;
    2) ;;
    *) return 1 ;;
  esac
  {
    IFS= read -r mode || [ -n "$mode" ] || return 1
    if IFS= read -r extra || [ -n "$extra" ]; then return 1; fi
  } <"$_JM_SD/$name.mode" || return 1
  [[ "$mode" =~ ^[0-7]{3,4}$ ]] || return 1
  jm_write_file_atomic "$target" "$mode" "$_JM_SD/$name"
}
