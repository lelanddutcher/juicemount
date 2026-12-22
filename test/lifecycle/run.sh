#!/bin/bash
# Measures "the volume comes back by itself" on a real Mac. See README.md.
# For a test Mac only. It never forces an unmount. These steps end a process or
# the system on purpose: service-kill, update-mounted, update-open, restart, crash.
set -u
export LC_ALL=C

LIMIT="${LIFECYCLE_LIMIT:-60}"
STATE="${LIFECYCLE_STATE:-$HOME/juicemount-lifecycle}"
AGENTS="${LIFECYCLE_AGENTS:-$HOME/Library/LaunchAgents}"
CONTROL="${LIFECYCLE_CONTROL:-127.0.0.1:11050}" # the app's local status port
HOLD="${LIFECYCLE_HOLD:-75}"                    # longer than the one minute between two release attempts
IO_LIMIT="${LIFECYCLE_IO_LIMIT:-10}"
LABEL=com.juicemount.lifecycle-check
SELF="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
CONFIRM="This Mac holds no real work"

plan() { # who | what, in order. test_run.sh compares it with README.md
    cat <<'PLAN'
agent  | ./run.sh begin /Volumes/<name>
person | Install the RELEASED build, finish the setup, click Start, answer the prompts
person | ./run.sh start
agent  | ./run.sh quit
agent  | ./run.sh relaunch
agent  | ./run.sh update-mounted <A.app>
agent  | ./run.sh service-kill
agent  | ./run.sh update <B.app>
agent  | ./run.sh update-mounted <A.app>
agent  | ./run.sh update-open <B.app>
agent  | ./run.sh restart
agent  | ./run.sh crash
person | Click Stop everything
person | ./run.sh arm stopped-restart
person | Apple menu, Restart. Log in, wait 60 seconds
person | ./run.sh arm stopped-logout
person | Log out, log in, wait 60 seconds
person | Click Start, wait until the volume is there
person | ./run.sh arm logout
person | Log out, log in, wait 60 seconds
person | Click Stop everything, then: sudo rmdir /Volumes/<name>
person | Click Start and Cancel the password prompt. Click Mount Now and type the password
person | ./run.sh note cancelled-prompt PASS|FAIL "<what you saw>"
person | Click Stop everything
agent  | ./run.sh install <RELEASED.app>
person | Click Start, wait until the volume is there
agent  | ./run.sh update <A.app>
agent  | ./run.sh finish
PLAN
}
REQUIRED="start
quit
relaunch
update-mounted from a released build
service-kill
update from a new build
update-mounted from a new build
update-open
restart
crash
crash: uploads
stopped-restart
stopped-logout
logout
cancelled-prompt
update from a released build"

die() { echo "lifecycle: $*" >&2; exit 1; }

# bounded <seconds> <command...>: 124 after the limit. A command that is stuck
# in the kernel, on a dead mount, is left behind and never waited for.
bounded() {
    local left=$(($1 * 5)) pid; shift
    "$@" & pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        [ "$left" -gt 0 ] || { kill -9 "$pid" 2>/dev/null; disown "$pid" 2>/dev/null; return 124; }
        left=$((left - 1)); sleep 0.2
    done
    wait "$pid"
}
# ask <seconds> <command...>: its output. Through a file, because a pipe would
# wait for a command that is left behind.
ask() {
    local id="$$.$RANDOM" rc
    bounded "$@" > "$STATE/ask.$id" 2>/dev/null; rc=$?
    cat "$STATE/ask.$id"; rm -f "${STATE:?}/ask.${id:?}"
    return "$rc"
}

load() {
    [ -f "$STATE/config" ] || die "run '$0 begin <mount point> [app]' first"
    { IFS= read -r MOUNT; IFS= read -r APP; } < "$STATE/config"
    ask 10 mount | grep ':/jm-' | grep -vqF " on $MOUNT (" && die "another JuiceMount volume is mounted on this Mac; nothing was done"
    return 0
}
mounted() { ask 10 mount | grep -qF " on $MOUNT ("; }
service() { pgrep -f 'juicemount-service --serve' | head -1; }
app_runs() { pgrep -x JuiceMount >/dev/null; }
folder() { ask "$IO_LIMIT" ls -ld "$MOUNT" || echo missing; }
health() { ask 6 curl -s -m 5 "http://$CONTROL/health" | tr -d ' \n' | grep -q '"nfs":"ok"'; }

# Windows and alerts of the app on the screen, counted from the window list.
# This needs no Accessibility permission, but a session with a screen.
# Layer 0 is a window, 8 a modal alert; the menu bar item has another layer.
# shellcheck disable=SC2016 # JavaScript
WINDOWS_JS='ObjC.import("CoreGraphics");
var all = ObjC.deepUnwrap(ObjC.castRefToObject($.CGWindowListCopyWindowInfo(17, 0))) || [];
var ours = all.filter(function (w) {
  return w.kCGWindowOwnerName == "JuiceMount" && (w.kCGWindowLayer == 0 || w.kCGWindowLayer == 8); });
all.length ? "windows " + ours.length : "unknown";'
windows() {
    local n; n="$(ask 10 osascript -l JavaScript -e "$WINDOWS_JS")"
    case "$n" in "windows "[0-9]*) echo "${n#windows }" ;; *) echo unknown ;; esac
}
prompts() { pgrep -f 'JuiceMount requests permission' 2>/dev/null | wc -l | tr -d ' '; }

# A mount row alone can belong to a dead server: write, read back, remove.
write_file() {
    local leaf=".juicemount-lifecycle-$$" text="lifecycle $$ $RANDOM" result
    printf '%s' "$text" | tee "$MOUNT/$leaf" 2> "$STATE/write-error" >/dev/null && [ "$(cat "$MOUNT/$leaf" 2>/dev/null)" = "$text" ]
    result=$?
    rm -f "${MOUNT:?}/${leaf:?}" 2>/dev/null
    return $result
}
WROTE=-
usable() {
    : > "$STATE/write-error"
    if bounded "$IO_LIMIT" write_file 2>/dev/null; then WROTE=script; return 0; fi
    # macOS may refuse this script the network volume. The service writes and
    # removes its own file through the mount; then that check counts.
    if grep -q 'Operation not permitted' "$STATE/write-error" && health; then WROTE=service; return 0; fi
    return 1
}

row() { # <step> <want> <seconds> <windows> <prompts> <result> <note>
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$@" >> "$STATE/results.tsv"
    echo "$6 $1: $2 after $3 s, windows $4, password prompts $5${7:+ ($7)}"
}

# measure <step> <mounted|gone|off> [limit]: one row. "off": the volume must
# stay away for the whole limit. PASS needs 0 windows and 0 password prompts.
# HAND: right, but the windows could not be counted. Look at the screen.
measure() {
    local step="$1" want="$2" limit="${3:-$LIMIT}" start now seen=0 asked=0 w p took=- result=FAIL note=""
    start="$(date +%s)"
    WROTE=-
    while :; do
        w="$(windows)"; p="$(prompts)"
        if [ "$w" = unknown ]; then seen=unknown; elif [ "$seen" != unknown ] && [ "$w" -gt "$seen" ]; then seen="$w"; fi
        [ "$p" -gt "$asked" ] && asked="$p"
        now=$(($(date +%s) - start))
        if [ "$want" = off ]; then
            mounted && break
            [ "$now" -lt "$limit" ] || { took="$now"; break; }
        else
            if [ "$want" = mounted ]; then mounted && usable; else ! mounted; fi && { took="$now"; break; }
            [ "$now" -lt "$limit" ] || break
        fi
        sleep 1
    done
    if [ "$took" != - ] && [ "$asked" = 0 ]; then
        case "$seen" in
        0) result=PASS ;;
        unknown) result=HAND; note="look at the screen: no JuiceMount window or alert?" ;;
        esac
    fi
    [ "$WROTE" = service ] && note="$note${note:+; }write check by the service"
    row "$step" "$want" "$took" "$seen" "$asked" "$result" "$note"
    [ "$result" != FAIL ]
}

# After a boot that removed the mount folder, only an administrator can make it
# again. Accepted: no password prompt while the app is closed.
measure_without_folder() {
    local step="$1" start asked=0 p result=WAITS note
    note="macOS removed the folder at boot; the volume waits for the app. Open the app and type the password once"
    start="$(date +%s)"
    while [ $(($(date +%s) - start)) -lt "$LIMIT" ]; do
        mounted && { measure "$step" mounted; return; }
        p="$(prompts)"; [ "$p" -gt "$asked" ] && asked="$p"
        sleep 1
    done
    if app_runs; then
        [ "$asked" = 1 ] || { result=FAIL; note="folder removed at boot, app open: exactly one prompt expected"; }
    elif [ "$asked" != 0 ]; then
        result=FAIL; note="password prompt without the app"
    fi
    row "$step" "mounted or waiting" "$LIMIT" - "$asked" "$result" "$note"
    [ "$result" != FAIL ]
}

# The app's own Quit, as Cmd-Q sends it. Needs a session with a screen.
# shellcheck disable=SC2016 # JavaScript
QUIT_JS='ObjC.import("AppKit");
var apps = $.NSRunningApplication.runningApplicationsWithBundleIdentifier("com.juicemount.app").js;
apps.forEach(function (a) { a.terminate; }); "asked " + apps.length;'
quit_app() { # <step>
    app_runs || die "the app does not run; open it first"
    case "$(ask 10 osascript -l JavaScript -e "$QUIT_JS")" in
    "asked "[1-9]*) ;;
    *) ask 10 osascript -e 'tell application id "com.juicemount.app" to quit' >/dev/null ||
        die "not measured: this session may not ask the app to quit. Use the Terminal on the screen" ;;
    esac
    measure "$1" gone || return 1
    for _ in $(seq "$LIMIT"); do app_runs || return 0; sleep 1; done
    row "$1" "app ended" - - - FAIL "the volume is gone, but the app still runs"
    return 1
}

pending() { # files that wait for upload; "unknown" without an answer
    local s; s="$(ask 6 curl -s -m 5 "http://$CONTROL/spool" | tr -d ' \n')"
    case "$s" in
    *'"enabled":false'*) echo 0 ;;
    *'"pending_files":'*) s="${s#*\"pending_files\":}"; echo "${s%%[!0-9]*}" ;;
    *) echo unknown ;;
    esac
}
idle() { # nothing may be under way when a process is ended on purpose
    local n=unknown
    mounted || die "the volume is not mounted; nothing was done"
    for _ in $(seq "$LIMIT"); do
        n="$(pending)"
        [ "$n" = 0 ] && return 0
        sleep 1
    done
    die "uploads still pending ($n); nothing was done"
}

commit() { ask 10 defaults read "$1/Contents/Info" JMBuildCommit || echo unknown; }
kind() { # does this build know the hand-over?
    if grep -aqs waiting_for "$1/Contents/MacOS/juicemount-service"; then echo "a new build"; else echo "a released build"; fi
}
replace_app() { # <new app>; the previous copy is kept under a name that macOS does not open as an app
    if ! { bounded 300 ditto "$1" "$APP.new" && mv "$APP" "$STATE/previous-$(date +%s).app.off" && mv "$APP.new" "$APP"; }; then
        die "could not replace the app; the previous copy is in $STATE"
    fi
}
check_new_app() { # <new app>
    [ -d "${1:-}" ] || die "the new JuiceMount.app is missing"
    [ -d "$APP" ] || die "$APP is not installed"
    [ "$(commit "$1")" != unknown ] || die "the new app has no build id"
    [ "$(commit "$1")" != "$(commit "$APP")" ] || die "this build is already installed; use two builds of different commits"
}
wait_new_service() { # <old pid> [limit]
    local pid
    for _ in $(seq "${2:-$LIMIT}"); do
        pid="$(service)"; [ -n "$pid" ] && [ "$pid" != "$1" ] && return 0
        sleep 1
    done
    return 1
}
back_with_new_service() { # <step> <old pid> [limit]: one row
    if ! wait_new_service "$2" "${3:-$LIMIT}"; then
        row "$1" "new service" - - - FAIL "the previous service still runs, or none does"
        return 1
    fi
    measure "$1" mounted
}
kill_app() { # as a crash: the service keeps the volume
    pkill -9 -x JuiceMount; sleep 1
    mounted || die "the volume went away with the app; nothing was replaced"
}

xml() { printf '%s' "$1" | sed 's/&/\&amp;/g; s/</\&lt;/g; s/>/\&gt;/g'; }
agent_plist() { # <label> <file> <args...>
    local label="$1" file="$2" a; shift 2
    {
        echo '<?xml version="1.0" encoding="UTF-8"?>'
        echo '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">'
        echo "<plist version=\"1.0\"><dict><key>Label</key><string>$label</string><key>ProgramArguments</key><array>"
        for a in /bin/bash "$SELF" "$@"; do echo "<string>$(xml "$a")</string>"; done
        echo '</array><key>EnvironmentVariables</key><dict>'
        for a in LIFECYCLE_STATE="$STATE" LIFECYCLE_AGENTS="$AGENTS" LIFECYCLE_LIMIT="$LIMIT" LIFECYCLE_CONTROL="$CONTROL" \
            LIFECYCLE_HOLD="$HOLD" LIFECYCLE_IO_LIMIT="$IO_LIMIT" LIFECYCLE_INSIDE=1 PATH="$PATH"; do
            echo "<key>${a%%=*}</key><string>$(xml "${a#*=}")</string>"
        done
        echo '</dict><key>RunAtLoad</key><true/></dict></plist>'
    } > "$file"
}
arm() {
    mkdir -p "$AGENTS"
    echo "$1" > "$STATE/pending"
    folder > "$STATE/folder"
    agent_plist "$LABEL" "$AGENTS/$LABEL.plist" after-login
}
disarm() { rm -f "${AGENTS:?}/${LABEL:?}.plist" "${STATE:?}/pending"; }

# An SSH shell sees no windows and cannot ask the app to quit. So a step that
# comes over SSH runs in the session at the screen, and its output comes back.
at_the_screen() {
    local domain rc
    domain="gui/$(id -u)"
    ask 10 launchctl print "$domain" >/dev/null || die "nobody is logged in at the screen of this Mac"
    rm -f "${STATE:?}/run.exit"; : > "$STATE/run.out"
    agent_plist "$LABEL.run" "$STATE/run.plist" inside "$@"
    ask 10 launchctl bootout "$domain/$LABEL.run" >/dev/null
    ask 10 launchctl bootstrap "$domain" "$STATE/run.plist" >/dev/null || die "could not start the step at the screen"
    for _ in $(seq "${LIFECYCLE_STEP_LIMIT:-900}"); do [ -f "$STATE/run.exit" ] && break; sleep 1; done
    cat "$STATE/run.out"
    ask 10 launchctl bootout "$domain/$LABEL.run" >/dev/null
    [ -f "$STATE/run.exit" ] || die "the step did not end in time"
    rc="$(cat "$STATE/run.exit")"
    return "$rc"
}

found_on_this_mac() { # JuiceMount volumes and app state, one per line
    local p
    ask 10 mount | grep ':/jm-'
    [ -n "$(service)" ] && echo "a running JuiceMount service"
    for p in "$HOME/Library/Application Support/JuiceMount" "$HOME/.juicemount" "$1" "$2"; do [ -e "$p" ] && echo "$p"; done
    ask 10 defaults read com.juicemount.app >/dev/null && echo "JuiceMount settings of this user"
}

begin() {
    local found answer
    [ "${1#/Volumes/}" != "$1" ] || [ -n "${LIFECYCLE_ANY_PATH:-}" ] || die "the mount point must be /Volumes/<name>"
    mkdir -p "$STATE"
    if [ "$(cat "$STATE/owner" 2>/dev/null)" != "$1" ]; then
        found="$(found_on_this_mac "$1" "$2")"
        if [ -n "$found" ]; then
            printf 'This Mac already has JuiceMount data that this test did not create:\n%s\n' "$found"
            echo "The test kills processes, replaces the app and cuts the system during uploads. It can lose work."
            [ -t 0 ] || die "refused. Use a clean test Mac, or a person at a terminal must confirm"
            printf 'To go on, type exactly: %s\n> ' "$CONFIRM"
            IFS= read -r answer
            [ "$answer" = "$CONFIRM" ] || die "refused; nothing was done"
        fi
    fi
    echo "$1" > "$STATE/owner"
    printf '%s\n%s\n' "$1" "$2" > "$STATE/config"
    printf 'step\twant\tseconds\twindows\tprompts\tresult\tnote\n' > "$STATE/results.tsv"
    ask 10 sudo -n true || echo "note: sudo needs a password here. restart and crash need sudo without one, or a person."
    echo "results: $STATE/results.tsv"
}

finish() {
    local step last bad=0
    disarm
    cat "$STATE/results.tsv"; echo
    while IFS= read -r step; do
        last="$(awk -F'\t' -v s="$step" '$1 == s { r = $6 } END { print r }' "$STATE/results.tsv")"
        case "$last" in
        PASS) ;;
        WAITS) echo "NOTE    $step: after a restart the user must open the app and type the password once" ;;
        HAND) echo "LOOK    $step: check the screen, then: ./run.sh note '$step' PASS|FAIL \"<what you saw>\""; bad=1 ;;
        "") echo "MISSING $step"; bad=1 ;;
        esac
    done <<EOF
$REQUIRED
EOF
    if grep -q "$(printf '\tFAIL\t')" "$STATE/results.tsv"; then echo "a row failed"; bad=1; fi
    [ "$bad" = 0 ] && { echo "VERDICT: MERGE"; return 0; }
    echo "VERDICT: DO NOT MERGE YET"; return 1
}

step="${1:-}"
case "$step" in start|quit|relaunch|install|update|update-mounted|update-open|service-kill|restart|crash)
    # start always takes this way: then macOS asks for the network volume
    # permission of the after-login check while a person is there.
    if [ -z "${LIFECYCLE_INSIDE:-}" ] && { [ "$step" = start ] || [ -n "${SSH_CONNECTION:-}" ]; }; then
        load
        at_the_screen "$@"; exit
    fi ;;
esac

case "$step" in
plan|--dry-run) plan ;;
begin)
    [ $# -ge 2 ] || die "usage: $0 begin <mount point> [app]"
    begin "$2" "${3:-/Applications/JuiceMount.app}" ;;
inside)
    shift
    "$SELF" "$@" > "$STATE/run.out" 2>&1; echo $? > "$STATE/run.exit" ;;
start) # the user has clicked Start
    load; measure start mounted ;;
quit)
    load; idle; quit_app quit ;;
relaunch)
    load; bounded 20 open "$APP"; measure relaunch mounted ;;
install) # <app>: only replaces the app. The user has clicked Stop
    load; check_new_app "${2:-}"
    mounted && die "click Stop everything first"
    if app_runs; then quit_app "install: quit" || exit 1; fi
    replace_app "$2"; bounded 20 open "$APP"; echo "installed $(commit "$APP")" ;;
update) # <new app>: replace the app as an updater does, then open it
    load; check_new_app "${2:-}"; idle
    name="update from $(kind "$APP")"; old="$(service)"
    quit_app "update: quit" || exit 1
    replace_app "$2"; bounded 20 open "$APP"
    back_with_new_service "$name" "$old" ;;
update-mounted) # <new app>: the app is gone, but the previous service still holds the volume
    load; check_new_app "${2:-}"; idle
    name="update-mounted from $(kind "$APP")"; old="$(service)"
    kill_app; replace_app "$2"; bounded 20 open "$APP"
    back_with_new_service "$name" "$old" $((LIMIT + 60)) ;;
update-open) # <new app>: as update-mounted, with a file open for longer than one release attempt
    load; check_new_app "${2:-}"; idle
    [ "$(kind "$APP")" = "a new build" ] || die "install a new build first"
    old="$(service)"; file="$MOUNT/.juicemount-lifecycle-open"
    # shellcheck disable=SC2016 # expanded by the inner shell
    bounded "$IO_LIMIT" sh -c 'echo open > "$1"' - "$file" 2>/dev/null || die "not measured: this session may not write to the volume"
    idle
    tail -f "$file" >/dev/null 2>&1 & holder=$!
    kill_app; replace_app "$2"; bounded 20 open "$APP"
    kept=yes
    for _ in $(seq "$HOLD"); do
        if ! mounted || [ "$(service)" != "$old" ]; then kept=no; break; fi
        sleep 1
    done
    kill -0 "$holder" 2>/dev/null || kept=no
    kill "$holder" 2>/dev/null
    if [ "$kept" = no ]; then row update-open "kept while a file is open" - - - FAIL "the volume, its service or the open file went away"; exit 1; fi
    back_with_new_service update-open "$old" $((LIMIT + 60)) ;;
service-kill) # the service crashes; the volume is idle
    load; idle
    old="$(service)"
    [ -n "$old" ] || die "no service runs"
    kill -9 "$old"
    back_with_new_service service-kill "$old" ;;
restart) # quits the app as macOS does, then restarts
    load; idle
    ask 10 sudo -n true || die "sudo needs a password. Use: $0 arm restart, then restart from the Apple menu"
    arm restart
    quit_app "restart: quit" || { disarm; exit 1; }
    echo "restarting; the check runs by itself at the next login"
    sudo -n shutdown -r now ;;
crash) # the system stops without a shutdown while files are copied
    load; idle
    ask 10 sudo -n true || die "sudo needs a password. Use: $0 arm crash, copy files, then cut the power"
    arm crash
    copies="$MOUNT/juicemount-lifecycle-copy"; n=unknown
    ( mkdir -p "$copies" && for i in $(seq 200); do dd if=/dev/urandom of="$copies/$i" bs=1048576 count=20; done ) >/dev/null 2>&1 &
    copier=$!
    for _ in $(seq "$LIMIT"); do n="$(pending)"; [ "$n" != unknown ] && [ "$n" -gt 1 ] && break; sleep 1; done
    { [ "$n" != unknown ] && [ "$n" -gt 1 ]; } || { kill "$copier" 2>/dev/null; disarm; die "not measured: no upload was under way"; }
    echo "stopping the system with $n uploads under way"
    sudo -n reboot -n -q
    sleep "${LIFECYCLE_CUT_WAIT:-30}"; die "the system did not stop. Cut the power now, or stop the virtual machine" ;;
arm)
    load
    case "${2:-}" in
    restart|logout|crash) ;;
    stopped-restart|stopped-logout) mounted && die "click Stop everything first" ;;
    *) die "usage: $0 arm restart|logout|crash|stopped-restart|stopped-logout" ;;
    esac
    arm "$2"
    echo "now do it: ${2#stopped-}. The check runs by itself at the next login." ;;
after-login)
    load
    [ -f "$STATE/pending" ] || exit 0
    event="$(cat "$STATE/pending")"; rm -f "${STATE:?}/pending"
    now="$(folder)"
    printf '%s\tbefore: %s\tafter: %s\n' "$event" "$(cat "$STATE/folder")" "$now" >> "$STATE/folders.tsv"
    case "$event" in
    stopped-*) measure "$event" off ;;
    *) if [ "$now" = missing ] && ! mounted; then measure_without_folder "$event"; else measure "$event" mounted; fi ;;
    esac
    result=$?
    if [ "$event" = crash ]; then # what was copied must upload
        n=unknown
        for _ in $(seq $((LIMIT * 5))); do n="$(pending)"; [ "$n" = 0 ] && break; sleep 1; done
        if [ "$n" = 0 ]; then
            row "crash: uploads" "queue empty" - - - PASS ""
        else
            row "crash: uploads" "queue empty" - - - HAND "$n still pending: does the menu name each of them?"
        fi
    fi
    exit $result ;;
note) # <step> <PASS|FAIL> <what you saw>
    load
    case "${3:-}" in PASS|FAIL) ;; *) die "usage: $0 note <step> PASS|FAIL \"<what you saw>\"" ;; esac
    [ -n "${4:-}" ] || die "say what you saw"
    printf '%s\n' "$REQUIRED" | grep -qxF -- "$2" || die "unknown step: $2"
    row "$2" "by hand" - - - "$3" "$(printf '%s' "$4" | tr '\t\n' '  ')" ;;
finish)
    load; finish ;;
*) die "usage: $0 plan | begin|start|quit|relaunch|install|update|update-mounted|update-open|service-kill|restart|crash|arm|note|finish (see README.md)" ;;
esac
