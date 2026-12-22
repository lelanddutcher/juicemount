#!/bin/bash
# Measures "the volume comes back by itself" on a real Mac. See README.md.
# It never forces an unmount. Only two steps end a JuiceMount process:
# service-kill (the service) and update-mounted (the app).
set -u

LIMIT="${LIFECYCLE_LIMIT:-60}"
STATE="${LIFECYCLE_STATE:-$HOME/juicemount-lifecycle}"
AGENTS="${LIFECYCLE_AGENTS:-$HOME/Library/LaunchAgents}"
LABEL=com.juicemount.lifecycle-check
AGENT="$AGENTS/$LABEL.plist"
SELF="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"

die() { echo "lifecycle: $*" >&2; exit 1; }
load() {
    [ -f "$STATE/config" ] || die "run '$0 begin <mount point> [app]' first"
    { IFS= read -r MOUNT; IFS= read -r APP; } < "$STATE/config"
}
mounted() { mount | grep -qF " on $MOUNT ("; }

# Dialogs and windows the app shows, plus administrator prompts. "unknown"
# (no Accessibility permission for the terminal) can never count as zero.
alerts() {
    local windows prompt
    windows="$(osascript -e 'tell application "System Events" to if exists process "JuiceMount" then
        return count of windows of process "JuiceMount"
    else
        return 0
    end if' 2>/dev/null)" || { echo unknown; return; }
    case "$windows" in ''|*[!0-9]*) echo unknown; return ;; esac
    prompt="$(pgrep -f 'JuiceMount requests permission' 2>/dev/null | wc -l | tr -d ' ')"
    echo $((windows + prompt))
}

# A mount row alone can belong to a dead server: write, read back, remove.
usable() {
    local file="$MOUNT/.juicemount-lifecycle-$$" text="lifecycle $$ $RANDOM"
    ( printf '%s' "$text" > "$file" ) 2>/dev/null && [ "$(cat "$file" 2>/dev/null)" = "$text" ]
    local result=$?
    rm -f "$file" 2>/dev/null
    return $result
}

service() { pgrep -f 'juicemount-service --serve' | head -1; }

# measure <step> <mounted|gone|off>: one row with the time and the alerts seen.
# off: the volume must stay away for the whole limit, also one mounted moment fails.
measure() {
    local step="$1" want="$2" start now seen=0 a took=- result=FAIL
    start="$(date +%s)"
    while :; do
        a="$(alerts)"
        if [ "$a" = unknown ]; then seen=unknown; elif [ "$seen" != unknown ] && [ "$a" -gt "$seen" ]; then seen="$a"; fi
        now=$(($(date +%s) - start))
        if [ "$want" = off ]; then
            mounted && break
            [ "$now" -lt "$LIMIT" ] || { took="$now"; break; }
        else
            if [ "$want" = mounted ]; then mounted && usable; else ! mounted; fi && { took="$now"; break; }
            [ "$now" -lt "$LIMIT" ] || break
        fi
        sleep 1
    done
    [ "$took" != - ] && [ "$seen" = 0 ] && result=PASS
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$step" "$want" "$took" "$seen" "$(service)" "$result" >> "$STATE/results.tsv"
    echo "$result $step: $want after ${took} s (limit $LIMIT), alerts $seen"
    [ "$result" = PASS ]
}

quit_app() { osascript -e 'tell application "JuiceMount" to quit' >/dev/null 2>&1; }

replace_app() { # <new app>; keeps the previous copy
    if ! { ditto "$1" "$APP.new" && mv "$APP" "$STATE/previous-$(date +%s).app" && mv "$APP.new" "$APP"; }; then
        die "could not replace the app; the previous copy is in $STATE"
    fi
}

# new_service <old pid>: another service process runs now, or the step failed.
new_service() {
    local pid; pid="$(service)"
    [ -n "$pid" ] && [ "$pid" != "$1" ] && return
    sed -i.bak '$s/PASS$/FAIL/' "$STATE/results.tsv" && rm -f "$STATE/results.tsv.bak"
    die "FAIL: the previous service still runs, or none does"
}

arm() {
    mkdir -p "$AGENTS"
    echo "$1" > "$STATE/pending"
    cat > "$AGENT" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>$LABEL</string>
<key>ProgramArguments</key><array><string>/bin/bash</string><string>$SELF</string><string>after-login</string></array>
<key>EnvironmentVariables</key><dict><key>LIFECYCLE_STATE</key><string>$STATE</string></dict>
<key>RunAtLoad</key><true/>
</dict></plist>
PLIST
}

case "${1:-}" in
begin)
    [ $# -ge 2 ] || die "usage: $0 begin <mount point> [app]"
    mkdir -p "$STATE"
    printf '%s\n%s\n' "$2" "${3:-/Applications/JuiceMount.app}" > "$STATE/config"
    printf 'step\twant\tseconds\talerts\tservice_pid\tresult\n' > "$STATE/results.tsv"
    echo "results: $STATE/results.tsv" ;;
start) # the user has clicked Start
    load; measure start mounted ;;
quit)
    load; quit_app; measure quit gone ;;
relaunch)
    load; open "$APP"; measure relaunch mounted ;;
update) # <new app>: replace the bundle as an updater does, then open it
    load
    [ -d "${2:-}" ] || die "usage: $0 update <new JuiceMount.app>"
    old="$(service)"
    quit_app; measure "update: quit" gone || exit 1
    for _ in $(seq 30); do pgrep -x JuiceMount >/dev/null || break; sleep 1; done
    pgrep -x JuiceMount >/dev/null && die "the app did not quit; nothing was replaced"
    replace_app "$2"
    open "$APP"; measure update mounted || exit 1
    new_service "$old" ;;
update-mounted) # <new app>: the app is gone, but the previous service still holds the volume
    load
    [ -d "${2:-}" ] || die "usage: $0 update-mounted <new JuiceMount.app>"
    old="$(service)"
    pkill -9 -x JuiceMount; sleep 1
    mounted || die "the volume is not mounted; nothing was replaced"
    replace_app "$2"
    open "$APP"
    # The previous service still serves the volume, so wait for the new one first.
    for _ in $(seq "$LIMIT"); do pid="$(service)"; [ -n "$pid" ] && [ "$pid" != "$old" ] && break; sleep 1; done
    measure update-mounted mounted || exit 1
    new_service "$old" ;;
service-kill) # the service crashes while the volume is in use
    load
    old="$(service)"
    [ -n "$old" ] || die "no service runs"
    kill -9 "$old"; sleep 1
    measure service-kill mounted || exit 1
    new_service "$old" ;;
stopped) # the user has clicked Stop
    load; measure stopped gone ;;
arm) # restart | logout | power-off | stopped-restart
    load
    case "${2:-}" in
    restart|logout|power-off|stopped-restart) arm "$2" ;;
    *) die "usage: $0 arm restart|logout|power-off|stopped-restart" ;;
    esac
    echo "now do it: $2. The check runs by itself at the next login." ;;
after-login)
    load
    [ -f "$STATE/pending" ] || exit 0
    step="$(cat "$STATE/pending")"; rm -f "$STATE/pending"
    case "$step" in stopped-*) measure "$step" off ;; *) measure "$step" mounted ;; esac ;;
finish)
    load
    rm -f "$AGENT" "$STATE/pending"
    cat "$STATE/results.tsv"
    ! grep -q 'FAIL$' "$STATE/results.tsv" ;;
*) die "usage: $0 begin|start|quit|relaunch|update|update-mounted|service-kill|stopped|arm|finish (see README.md)" ;;
esac
