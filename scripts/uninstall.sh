#!/usr/bin/env bash
#
# uninstall.sh — remove JuiceMount from this Mac, safely.
#
# Best first: JuiceMount menu → "Stop everything", wait until no uploads are
# pending, then Quit. This script then does the rest:
#   1. Quits the app, then stops the background service
#      (com.juicemount.serving) so nothing is serving a volume.
#   2. Checks that no JuiceMount volume is still mounted and no JuiceMount
#      process still runs. If one is, it deletes NOTHING and says why. It
#      never unmounts by path (H-3): a path cannot prove which mount it is.
#   3. Only then stops the eject helper (com.juicemount.unmountd; needs an
#      administrator password), and removes what it showed you first.
#   4. If the write spool still holds files, those are UPLOADS THAT NEVER
#      REACHED THE SERVER — deleting them loses data. That removal requires
#      its own explicit confirmation (or --delete-pending-uploads).
#   5. Keychain items (the saved server password and agent tokens) are kept
#      unless you confirm, or pass --delete-keychain.
#
# What it removes:
#   - LaunchAgent            ~/Library/LaunchAgents/com.juicemount.agent.plist
#   - Legacy sudoers rule    /etc/sudoers.d/juicemount-mount   (needs sudo)
#   - App state              ~/.juicemount (local metadata cache, pin list)
#   - App support            ~/Library/Application Support/JuiceMount
#                            (incl. spool/ — see the warning above)
#   - Logs                   ~/Library/Logs/JuiceMount
#   - JuiceFS chunk cache    ~/.juicefs/cache (size shown before you confirm)
#   - UserDefaults           defaults delete com.juicemount.app
#   - Eject helper state     /Library/Application Support/JuiceMount (sudo)
#   - Eject helper log       /Library/Logs/JuiceMount (sudo)
#   - Keychain (if asked)    com.juicemount.redis-metadata, com.juicemount.agent-token
#
# What it leaves alone:
#   - /Applications/JuiceMount.app   (drag to Trash; that also removes its
#                                    background items from Login Items)
#   - macFUSE                        (System Settings or its installer)
#   - everything on your server      (Redis + object storage are untouched)
#
# Usage:
#   ./scripts/uninstall.sh                 # interactive
#   ./scripts/uninstall.sh --dry-run       # show the plan, change nothing
#   ./scripts/uninstall.sh --yes           # skip the main confirmation
#   ./scripts/uninstall.sh --yes --delete-keychain --delete-pending-uploads
#                                          # fully unattended, EVEN IF the
#                                          # spool holds un-uploaded files

set -u

# Refuse to run as root: $HOME would resolve to /var/root, every removal
# would silently miss the real user's data, and the gui-domain bootout
# targets the wrong UID. Run as the user who runs JuiceMount.
if [ "$(id -u)" -eq 0 ]; then
    echo "uninstall.sh: run as your normal user, not root (an administrator" >&2
    echo "password is requested only for the eject helper and its folders)." >&2
    exit 2
fi
# set -u catches UNSET, not EMPTY — and an empty $HOME would aim every
# rm -rf below at filesystem-root paths like /.juicemount.
if [ -z "${HOME}" ] || [ "${HOME}" = "/" ]; then
    echo "uninstall.sh: \$HOME is empty or / — refusing to construct removal paths." >&2
    exit 2
fi

# ---------------------------------------------------------------------------
# Flags

DRY_RUN=0
ASSUME_YES=0
DELETE_PENDING_UPLOADS=0
DELETE_KEYCHAIN=0

for arg in "$@"; do
    case "$arg" in
        --dry-run)                DRY_RUN=1 ;;
        --yes|-y)                 ASSUME_YES=1 ;;
        --delete-pending-uploads) DELETE_PENDING_UPLOADS=1 ;;
        --delete-keychain)        DELETE_KEYCHAIN=1 ;;
        -h|--help)
            sed -n '2,45p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "unknown flag: $arg (try --help)" >&2
            exit 2
            ;;
    esac
done

# ---------------------------------------------------------------------------
# Paths and names

USER_ID="$(id -u)"
LAUNCH_AGENT="$HOME/Library/LaunchAgents/com.juicemount.agent.plist"
LAUNCH_AGENT_LABEL="com.juicemount.agent"
SERVING_LABEL="com.juicemount.serving"
HELPER_LABEL="com.juicemount.unmountd"
SUDOERS_FILE="/etc/sudoers.d/juicemount-mount"
STATE_DIR="$HOME/.juicemount"
APP_SUPPORT_DIR="$HOME/Library/Application Support/JuiceMount"
SPOOL_DIR="$APP_SUPPORT_DIR/spool"
LOG_DIR="$HOME/Library/Logs/JuiceMount"
JUICEFS_CACHE_DIR="$HOME/.juicefs/cache"
DEFAULTS_DOMAIN="com.juicemount.app"
SYSTEM_SUPPORT_DIR="/Library/Application Support/JuiceMount"
SYSTEM_LOG_DIR="/Library/Logs/JuiceMount"
KEYCHAIN_SERVICES="com.juicemount.redis-metadata com.juicemount.agent-token"

# ---------------------------------------------------------------------------
# Helpers

info()  { printf '==> %s\n' "$*"; }
note()  { printf '    %s\n' "$*"; }
warn()  { printf 'WARNING: %s\n' "$*" >&2; }

KEPT=""
kept() { KEPT="${KEPT}    $*
"; }

# as_root <cmd...> — sudo without a prompt first; ask for the password only
# when a person is at the terminal and did not pass --yes.
as_root() {
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '    [dry-run] sudo %s\n' "$*"
        return 0
    fi
    if sudo -n "$@" 2>/dev/null; then
        return 0
    fi
    if [ -t 0 ] && [ "$ASSUME_YES" -ne 1 ]; then
        note "this step needs your administrator password: $*"
        sudo "$@"
        return $?
    fi
    return 1
}

du_h() {
    # Human size of a path, or "-" when absent. -x stays on one filesystem:
    # ~/.juicemount can contain a live FUSE mountpoint.
    if [ -e "$1" ]; then
        du -sxh "$1" 2>/dev/null | awk '{print $1}'
    else
        echo "-"
    fi
}

confirm() {
    # confirm <prompt> — returns 0 on explicit yes.
    local reply
    if [ ! -t 0 ] && [ ! -r /dev/tty ]; then
        warn "not running interactively and confirmation required — aborting. Use --yes."
        exit 1
    fi
    printf '%s [y/N] ' "$1"
    if [ -t 0 ]; then read -r reply; else read -r reply < /dev/tty; fi
    case "$reply" in
        y|Y|yes|YES) return 0 ;;
        *)           return 1 ;;
    esac
}

# jm_processes — prints "<kind> <pid> <command>" for each JuiceMount process
# (kind: app, serving, helper). A failed or malformed process query is
# uncertainty, never evidence of absence: it returns 2.
jm_processes() {
    local out line pid cmd kind count=0
    out="$(ps -axww -o pid=,comm=)" || return 2
    while IFS= read -r line; do
        [ -n "$line" ] || continue
        [[ "$line" =~ ^[[:space:]]*([0-9]+)[[:space:]]+(.+)$ ]] || return 2
        pid="${BASH_REMATCH[1]}"
        cmd="${BASH_REMATCH[2]}"
        count=$((count + 1))
        case "$cmd" in
            JuiceMount|*/JuiceMount) kind=app ;;
            juicemount-service|*/juicemount-service|juicemount-mount-probe|*/juicemount-mount-probe|*/Contents/MacOS/juicefs) kind=serving ;;
            juicemount-unmountd|*/juicemount-unmountd) kind=helper ;;
            *) continue ;;
        esac
        printf '%s %s %s\n' "$kind" "$pid" "$cmd"
    done <<< "$out"
    [ "$count" -gt 0 ] || return 2
}

# mount_table — the mount list, or status 2 when the query fails or is
# empty (a Mac always has "/"). Uncertainty is never absence.
mount_table() {
    local out
    out="$(mount)" || return 2
    [ -n "$out" ] || return 2
    printf '%s\n' "$out"
}

# The folders this script deletes, also in their /private and resolved
# spellings, since mount(8) prints the kernel's path.
GUARD_ROOTS=()
for d in "$STATE_DIR" "$APP_SUPPORT_DIR" "$LOG_DIR" "$JUICEFS_CACHE_DIR"; do
    GUARD_ROOTS+=("$d" "/private$d")
    real="$(cd "$d" 2>/dev/null && pwd -P)" && GUARD_ROOTS+=("$real")
done

# jm_mounts — prints each JuiceMount volume, and each mount inside a folder
# this script deletes (the engine's fuse-internal and its generations):
#   127.0.0.1:/jm-<32 hex>[/<name>] on /Volumes/NAME (nfs, ...)   current
#   127.0.0.1:/ on /Volumes/NAME (nfs, ...)                        0.4 and older
#   JuiceFS:<vol name> on PATH (macfuse, ...)                      engine mount
# A <name> holds no "/", so the first " on /" ends the source even when the
# name contains spaces or " on ". Patterns sit in variables for bash 3.2.
jm_mounts() {
    local out line root
    local nfs_re='^127\.0\.0\.1:/(jm-[0-9a-f]{32}(/[^/]*)?)? on (/.*) \(nfs[,)]'
    local fuse_re='^JuiceFS:[^/]* on (/.*) \((macfuse|osxfuse|fuse)'
    out="$(mount_table)" || return 2
    while IFS= read -r line; do
        if [[ "$line" =~ $nfs_re ]]; then
            printf '%s\n' "${BASH_REMATCH[3]}"
        elif [[ "$line" =~ $fuse_re ]]; then
            printf '%s\n' "${BASH_REMATCH[1]}"
        else
            for root in "${GUARD_ROOTS[@]}"; do
                case "$line" in
                    *" on $root ("*|*" on $root/"*) printf '%s (or inside it)\n' "$root"; break ;;
                esac
            done
        fi
    done <<< "$out"
    return 0
}

# count_spool — files in the write spool (uploads that never reached the
# server), or status 2 when the spool cannot be read completely.
count_spool() {
    local list
    [ -e "$SPOOL_DIR" ] || { echo 0; return 0; }
    list="$(find "$SPOOL_DIR" -type f ! -name 'manifest.log')" || return 2
    if [ -z "$list" ]; then echo 0; else printf '%s\n' "$list" | wc -l | tr -d ' '; fi
}

# ---------------------------------------------------------------------------
# 1. What runs and what is mounted now

info "Checking what JuiceMount is running and what it has mounted"
PROCS="$(jm_processes)" || { warn "cannot query processes; nothing was changed."; exit 1; }
MOUNTS="$(jm_mounts)" || { warn "cannot query mounts; nothing was changed."; exit 1; }
if [ -n "$PROCS" ]; then
    printf '%s\n' "$PROCS" | while read -r kind pid cmd; do note "running ($kind): $cmd (pid $pid)"; done
else
    note "no JuiceMount process."
fi
if [ -n "$MOUNTS" ]; then
    printf '%s\n' "$MOUNTS" | while IFS= read -r mp; do note "mounted: $mp"; done
    note "Best first: JuiceMount menu → Stop everything, wait for pending"
    note "uploads to reach zero, then Quit."
else
    note "no JuiceMount volume mounted."
fi

# ---------------------------------------------------------------------------
# 2. The plan — shown before anything changes

KEYCHAIN_FOUND=""
for svc in $KEYCHAIN_SERVICES; do
    if security find-generic-password -s "$svc" >/dev/null 2>&1; then
        KEYCHAIN_FOUND="$KEYCHAIN_FOUND $svc"
    fi
done

info "Plan"
note "stop: quit JuiceMount.app"
note "stop: launchctl bootout gui/$USER_ID/$SERVING_LABEL   (background service)"
note "stop: sudo launchctl bootout system/$HELPER_LABEL   (eject helper; only when nothing is mounted)"
echo ""
info "Then, only if nothing is mounted or running, remove:"
printf '    %-62s %8s\n' "PATH" "SIZE"
printf '    %-62s %8s\n' "$LAUNCH_AGENT" "$(du_h "$LAUNCH_AGENT")"
printf '    %-62s %8s\n' "$SUDOERS_FILE (needs sudo)" "$(du_h "$SUDOERS_FILE")"
printf '    %-62s %8s\n' "$STATE_DIR" "$(du_h "$STATE_DIR")"
printf '    %-62s %8s\n' "$APP_SUPPORT_DIR" "$(du_h "$APP_SUPPORT_DIR")"
printf '    %-62s %8s\n' "$LOG_DIR" "$(du_h "$LOG_DIR")"
printf '    %-62s %8s\n' "$JUICEFS_CACHE_DIR (chunk cache)" "$(du_h "$JUICEFS_CACHE_DIR")"
printf '    %-62s %8s\n' "$SYSTEM_SUPPORT_DIR (needs sudo)" "$(du_h "$SYSTEM_SUPPORT_DIR")"
printf '    %-62s %8s\n' "$SYSTEM_LOG_DIR (needs sudo)" "$(du_h "$SYSTEM_LOG_DIR")"
printf '    %-62s %8s\n' "UserDefaults domain $DEFAULTS_DOMAIN" "-"
if [ -n "$KEYCHAIN_FOUND" ]; then
    if [ "$DELETE_KEYCHAIN" -eq 1 ]; then
        note "Keychain:$KEYCHAIN_FOUND (--delete-keychain)"
    else
        note "Keychain:$KEYCHAIN_FOUND (kept unless you confirm)"
    fi
fi
echo ""
note "metadata.db is only a local cache of the server's metadata. Your media"
note "on the server is NOT touched. Left alone: /Applications/JuiceMount.app"
note "(its bundled juicefs goes with it) and macFUSE."
echo ""

# Spool check — pending uploads are data that exists ONLY on this Mac.
SPOOL_FILES="$(count_spool 2>/dev/null)" || SPOOL_FILES=unreadable
if [ "$SPOOL_FILES" = unreadable ]; then
    warn "cannot read all of $SPOOL_DIR; it is kept (it may hold unsent saves)."
elif [ "$SPOOL_FILES" -gt 0 ]; then
    echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
    warn "the write spool still contains $SPOOL_FILES file(s), $(du_h "$SPOOL_DIR") at:"
    warn "  $SPOOL_DIR"
    warn "These are saves that NEVER finished uploading to your server."
    warn "Deleting them is PERMANENT DATA LOSS. To send them instead: start"
    warn "JuiceMount and wait for 'Pending uploads' to reach zero."
    echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
    echo ""
fi

if [ "$DRY_RUN" -eq 1 ]; then
    if [ -n "$MOUNTS" ]; then
        note "A real run stops the app and the service first. If a volume above"
        note "is still mounted after that, it deletes nothing."
    fi
    info "--dry-run: nothing was changed. Re-run without --dry-run to uninstall."
    exit 0
fi

if [ "$ASSUME_YES" -ne 1 ]; then
    confirm "Proceed with uninstall?" || { echo "aborted."; exit 1; }
fi

# ---------------------------------------------------------------------------
# 3. Quit the app, then stop the background service

info "Quitting JuiceMount"
if printf '%s\n' "$PROCS" | grep -q '^app '; then
    pkill -TERM -x JuiceMount 2>/dev/null || true
    waited=0
    while jm_processes | grep -q '^app ' && [ "$waited" -lt 20 ]; do
        sleep 1
        waited=$((waited + 1))
    done
    if jm_processes | grep -q '^app '; then
        warn "still running after ${waited}s — sending SIGKILL to the app (the service keeps the saves)"
        pkill -KILL -x JuiceMount 2>/dev/null || true
        sleep 1
    fi
else
    note "not running."
fi

info "Stopping the background service ($SERVING_LABEL)"
launchctl bootout "gui/$USER_ID/$SERVING_LABEL" 2>/dev/null || true
# The service drains and ejects on SIGTERM. Never kill it: it may be writing.
waited=0
while jm_processes | grep -q '^serving ' && [ "$waited" -lt 30 ]; do
    sleep 1
    waited=$((waited + 1))
done

# ---------------------------------------------------------------------------
# 4. Refuse every deletion while anything is still mounted or running

PROCS="$(jm_processes)" || { warn "cannot query processes; nothing was deleted."; exit 1; }
MOUNTS="$(jm_mounts)" || { warn "cannot query mounts; nothing was deleted."; exit 1; }
ACTIVE="$(printf '%s\n' "$PROCS" | grep -E '^(app|serving) ' || true)"
if [ -n "$ACTIVE" ] || [ -n "$MOUNTS" ]; then
    [ -z "$ACTIVE" ] || printf '%s\n' "$ACTIVE" | while read -r kind pid cmd; do warn "still running: $cmd (pid $pid)"; done
    [ -z "$MOUNTS" ] || printf '%s\n' "$MOUNTS" | while IFS= read -r mp; do warn "still mounted: $mp"; done
    warn "Nothing was deleted. Open JuiceMount, choose Stop everything, wait"
    warn "for pending uploads, Quit, then run this again. If a volume stays"
    warn "mounted, restart the Mac and run this again. The eject helper is"
    warn "kept so JuiceMount can still eject."
    exit 1
fi
note "nothing mounted, nothing serving."

info "Stopping the eject helper ($HELPER_LABEL)"
# Stopped means: no longer loaded (it is started on demand, so an idle
# helper shows no process) AND a successful process query shows none.
helper_gone() {
    local procs
    procs="$(jm_processes)" || return 1
    ! printf '%s\n' "$procs" | grep -q '^helper '
}
HELPER_STOPPED=0
if as_root launchctl bootout "system/$HELPER_LABEL" 2>/dev/null ||
    ! launchctl print "system/$HELPER_LABEL" >/dev/null 2>&1; then
    waited=0
    until helper_gone || [ "$waited" -ge 10 ]; do
        sleep 1
        waited=$((waited + 1))
    done
    helper_gone && HELPER_STOPPED=1
fi
if [ "$HELPER_STOPPED" -eq 1 ]; then
    note "stopped."
else
    warn "could not stop the eject helper, or could not prove it stopped."
    kept "eject helper and $SYSTEM_SUPPORT_DIR, $SYSTEM_LOG_DIR — rerun in a Terminal to give the password"
fi

# Count the spool again now that nothing can add to it: a save made while
# the app and service stopped counts. A SEPARATE, explicit confirmation if
# un-uploaded spool data exists; an unreadable spool is kept.
REMOVE_APP_SUPPORT=1
if ! SPOOL_FILES="$(count_spool)"; then
    REMOVE_APP_SUPPORT=0
    kept "$APP_SUPPORT_DIR (the spool could not be read completely)"
elif [ "$SPOOL_FILES" -gt 0 ]; then
    if [ "$DELETE_PENDING_UPLOADS" -eq 1 ]; then
        warn "--delete-pending-uploads given: deleting $SPOOL_FILES un-uploaded file(s)."
    elif [ "$ASSUME_YES" -ne 1 ] && confirm "DELETE the $SPOOL_FILES un-uploaded file(s) in the spool (PERMANENT)?"; then
        :
    else
        REMOVE_APP_SUPPORT=0
        kept "$APP_SUPPORT_DIR (un-uploaded spool files)"
    fi
fi

# ---------------------------------------------------------------------------
# 5. Remove

remove_dir() {
    # remove_dir <path> — refuses a path that is, or contains, a mount point,
    # and refuses when the mount list cannot be read.
    local p="$1" table
    if [ ! -e "$p" ] && [ ! -L "$p" ]; then
        return 0
    fi
    if ! table="$(mount_table)"; then
        warn "cannot query mounts — NOT deleting $p."
        kept "$p (mounts could not be checked)"
        return 1
    fi
    case "$table" in
        *" on $p ("*|*" on $p/"*)
            warn "$p still contains an active mount — NOT deleting."
            kept "$p (contains a mount)"
            return 1 ;;
    esac
    if ! rm -rf "$p"; then
        warn "could not fully remove $p."
        kept "$p (partly removed)"
        return 1
    fi
    note "removed $p"
}

info "LaunchAgent"
if [ -f "$LAUNCH_AGENT" ]; then
    launchctl bootout "gui/$USER_ID/$LAUNCH_AGENT_LABEL" 2>/dev/null || true
    rm -f "$LAUNCH_AGENT"
    note "removed $LAUNCH_AGENT"
fi

info "Legacy sudoers rule"
if [ -f "$SUDOERS_FILE" ]; then
    if as_root rm -f "$SUDOERS_FILE"; then
        note "removed $SUDOERS_FILE"
    else
        kept "$SUDOERS_FILE — remove it with: sudo rm $SUDOERS_FILE"
    fi
fi

info "Local state, logs and cache"
remove_dir "$STATE_DIR" || true
if [ "$REMOVE_APP_SUPPORT" -eq 1 ]; then
    remove_dir "$APP_SUPPORT_DIR" || true
fi
remove_dir "$LOG_DIR" || true
remove_dir "$JUICEFS_CACHE_DIR" || true

info "Eject helper state and log"
if [ "$HELPER_STOPPED" -eq 1 ]; then
    for d in "$SYSTEM_SUPPORT_DIR" "$SYSTEM_LOG_DIR"; do
        [ -e "$d" ] || continue
        if as_root rm -rf "$d"; then
            note "removed $d"
        else
            kept "$d — remove it with: sudo rm -rf \"$d\""
        fi
    done
fi

info "Keychain"
if [ -n "$KEYCHAIN_FOUND" ]; then
    if [ "$DELETE_KEYCHAIN" -eq 1 ] || { [ "$ASSUME_YES" -ne 1 ] && confirm "Delete the saved server password and agent tokens from your Keychain? (you pair again after a reinstall)"; }; then
        for svc in $KEYCHAIN_FOUND; do
            n=0
            while [ "$n" -lt 20 ] && security delete-generic-password -s "$svc" >/dev/null 2>&1; do
                n=$((n + 1))
            done
            note "deleted $n Keychain item(s) for $svc"
        done
    else
        kept "Keychain items:$KEYCHAIN_FOUND (rerun with --delete-keychain)"
    fi
fi

info "UserDefaults"
if defaults read "$DEFAULTS_DOMAIN" >/dev/null 2>&1; then
    defaults delete "$DEFAULTS_DOMAIN" 2>/dev/null || true
    note "deleted defaults domain $DEFAULTS_DOMAIN"
fi

# ---------------------------------------------------------------------------

echo ""
if [ -n "$KEPT" ]; then
    info "Uninstall finished; these were kept:"
    printf '%s' "$KEPT"
else
    info "Uninstall complete."
fi
note "Last step: drag /Applications/JuiceMount.app to the Trash. That also"
note "removes its background items from System Settings → Login Items."
note "macFUSE stays installed. Nothing on your server was touched."
