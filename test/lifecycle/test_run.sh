#!/bin/bash
# shellcheck disable=SC2016 # the stand-ins expand their own variables
# Checks run.sh's own judgement with stand-in commands. No Mac, no JuiceMount.
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "${work:?}"' EXIT
trap 'echo "FAIL: line $LINENO"' ERR
mkdir -p "$work/bin" "$work/volume" "$work/home"
unset SSH_CONNECTION
export HOME="$work/home" PATH="$work/bin:$PATH" WORK="$work" LIFECYCLE_ANY_PATH=1 LIFECYCLE_STEP_LIMIT=60 LIFECYCLE_CUT_WAIT=0
export LIFECYCLE_STATE="$work/state" LIFECYCLE_AGENTS="$work/agents" LIFECYCLE_LIMIT=1 LIFECYCLE_HOLD=2 LIFECYCLE_IO_LIMIT=2

# The Mac: on = mounted, app = the app runs, pid = the service, open-pid = the
# service after the next launch of the app, stopped = the user's Stop.
stub() { printf '#!/bin/bash\n%s\n' "$2" > "$work/bin/$1"; chmod +x "$work/bin/$1"; }
stub mount '[ ! -f "$WORK/on" ] || echo "127.0.0.1:/jm-0123 on $WORK/volume (nfs)"; [ ! -f "$WORK/other" ] || echo "127.0.0.1:/jm-9999 on /Volumes/Work (nfs)"'
stub osascript 'case "$*" in
*CGWindowList*) [ ! -f "$WORK/blind" ] || exit 1; echo "windows $(cat "$WORK/windows")" ;;
*terminate*) [ ! -f "$WORK/deaf" ] || { echo "asked 0"; exit 0; }; echo "asked 1"; [ -f "$WORK/stuck" ] || rm -f "${WORK:?}/on" "${WORK:?}/app" ;;
*"to quit"*) exit 1 ;; esac'
stub open 'touch "$WORK/app"; [ -f "$WORK/stopped" ] || touch "$WORK/on"; [ ! -f "$WORK/open-pid" ] || cp "$WORK/open-pid" "$WORK/pid"'
stub pgrep 'case "$*" in
*juicemount-service*) p="$(cat "$WORK/pid")"; if [ -f "$WORK/launchd" ] && ! kill -0 "$p" 2>/dev/null; then p=45; fi; [ -z "$p" ] || echo "$p" ;;
*permission*) cat "$WORK/prompts" ;;
*) [ -f "$WORK/app" ] && echo 7 ;; esac'
stub pkill 'rm -f "${WORK:?}/app"'
stub curl 'case "$*" in */health) cat "$WORK/health" ;; */spool) cat "$WORK/spool" ;; esac'
stub defaults 'case "$2" in com.juicemount.app) [ -f "$WORK/settings" ] ;; *) cat "$(dirname "$(dirname "$2")")/build" ;; esac'
stub sudo '[ ! -f "$WORK/nosudo" ] || exit 1; [ "$2" = true ] || echo "${*:2}" >> "$WORK/system"'
stub ditto 'cp -R "$1" "$2"'
stub dd '[ ! -f "$WORK/copying" ] || printf "{ \"enabled\": true,\n \"pending_files\": 5 }" > "$WORK/spool"'
stub sleep 'exec /bin/sleep 0.05'
stub cat 'case "$*" in *volume/.juicemount*) [ ! -f "$WORK/hang" ] || exec /bin/sleep 60 ;; esac; exec /bin/cat "$@"'
stub tee 'if [ -f "$WORK/refused" ]; then echo "tee: Operation not permitted" >&2; exit 1; fi; exec /usr/bin/tee "$@"'
cat > "$work/bin/launchctl" <<'PY'
#!/usr/bin/env python3
# Runs the generated plist as launchd does: its arguments, its environment.
import os, plistlib, subprocess, sys
work = os.environ["WORK"]
if sys.argv[1] == "print":
    sys.exit(os.path.exists(work + "/nobody"))
if sys.argv[1] == "bootstrap":
    with open(sys.argv[3], "rb") as f:
        p = plistlib.load(f)
    env = dict(p["EnvironmentVariables"], WORK=work, HOME=os.environ["HOME"])
    open(work + "/at-the-screen", "a").write(" ".join(p["ProgramArguments"][2:]) + "\n")
    subprocess.Popen(p["ProgramArguments"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
PY
chmod +x "$work/bin/launchctl"

run() { "$here/run.sh" "$@" >"$work/out" 2>&1; }
expect() { # <0|1> <what> <args...>
    local want="$1" what="$2" got=0; shift 2
    run "$@" || got=1
    [ "$got" = "$want" ] || { echo "FAIL: $what"; cat "$work/out"; exit 1; }
}
said() { grep -qF -- "$1" "$work/out" || { echo "FAIL: expected the text: $1"; cat "$work/out"; exit 1; }; }
last() { # <step> <result>: the newest row of a step
    local got; got="$(awk -F'\t' -v s="$1" '$1 == s { r = $6 } END { print r }' "$work/state/results.tsv")"
    [ "$got" = "$2" ] || { echo "FAIL: row $1 is '$got', want $2"; cat "$work/state/results.tsv"; exit 1; }
}
new_app() { # <name> <build id> <released|new>
    mkdir -p "$work/$1.app/Contents/MacOS"; echo "$2" > "$work/$1.app/build"
    if [ "$3" = new ]; then echo waiting_for; else echo old; fi > "$work/$1.app/Contents/MacOS/juicemount-service"
}
new_app R r1 released; new_app A a1 new; new_app B b1 new
echo 0 > "$work/windows"; : > "$work/prompts"; echo 42 > "$work/pid"
echo '{ "components": { "nfs": "ok" } }' > "$work/health"; printf '{ "enabled": true,\n "pending_files": 0 }' > "$work/spool"

# The plan is the README's plan, and every command in it exists.
"$here/run.sh" plan > "$work/plan"; "$here/run.sh" --dry-run | diff - "$work/plan"
sed -n '/^```plan$/,/^```$/p' "$here/README.md" | sed '1d;$d' | diff "$work/plan" - || { echo "FAIL: README.md and '$0 plan' differ"; exit 1; }
sed -n 's/.*\.\/run\.sh \([a-z-]*\).*/\1/p' "$work/plan" | sort -u | while read -r command; do
    grep -qE "^$command\)" "$here/run.sh" || { echo "FAIL: the plan names '$command', which does not exist"; exit 1; }
done

# begin never starts by itself on a Mac that is in use.
expect 1 "needs begin" quit
LIFECYCLE_ANY_PATH='' expect 1 "a mount point outside /Volumes" begin "$work/volume" "$work/JuiceMount.app"
rmdir "$work/volume"; : > "$work/pid"
refuse() { expect 1 "begin with $1" begin "$work/volume" "$work/JuiceMount.app" </dev/null; said "$2"; said refused; [ ! -f "$work/state/config" ]; }
touch "$work/other"; refuse "another volume" "/Volumes/Work"; rm "$work/other"
echo 42 > "$work/pid"; refuse "a running service" "a running JuiceMount service"; : > "$work/pid"
touch "$work/settings"; refuse "settings" "JuiceMount settings"; rm "$work/settings"
mkdir -p "$work/home/Library/Application Support/JuiceMount"; refuse "app state" "Application Support/JuiceMount"
at_terminal() { printf '%s\n' "$1" | script -qec "'$here/run.sh' begin '$work/volume' '$work/JuiceMount.app'" /dev/null > "$work/out" 2>&1; }
if script -qec true /dev/null >/dev/null 2>&1 </dev/null; then
    at_terminal "yes" && { echo "FAIL: 'yes' is not the exact text"; exit 1; }
    [ ! -f "$work/state/config" ]
    at_terminal "This Mac holds no real work" || { echo "FAIL: the exact text"; cat "$work/out"; exit 1; }
    [ -f "$work/state/config" ]; rm "$work/state/config" "$work/state/owner"
fi
rm -r "$work/home/Library"
expect 0 "a clean Mac" begin "$work/volume" "$work/JuiceMount.app"
touch "$work/nosudo"; mkdir -p "$work/volume"; cp -R "$work/R.app" "$work/JuiceMount.app"; echo 42 > "$work/pid"
expect 0 "again, over its own test" begin "$work/volume" "$work/JuiceMount.app"; said "sudo needs a password"
rm "$work/nosudo"
touch "$work/other"; expect 1 "another volume appeared" quit; said "another JuiceMount volume"; rm "$work/other"

# start runs in the session at the screen, like every step that comes over SSH.
touch "$work/nobody"; expect 1 "nobody at the screen" start; said "nobody is logged in"; rm "$work/nobody"
touch "$work/on" "$work/app"
expect 0 "start" start; last start PASS; grep -qx "inside start" "$work/at-the-screen"
SSH_CONNECTION=x expect 0 "quit over SSH" quit; last quit PASS; grep -qx "inside quit" "$work/at-the-screen"
expect 0 "relaunch" relaunch; last relaunch PASS

# What counts as "back", and what an alert, a prompt or a refusal does.
rm "$work/on"; touch "$work/stopped"; expect 1 "not mounted in time" relaunch; last relaunch FAIL; rm "$work/stopped"
echo 1 > "$work/windows"; expect 1 "a window is a failure" relaunch; echo 0 > "$work/windows"
echo 9 > "$work/prompts"; expect 1 "a password prompt is a failure" relaunch; : > "$work/prompts"
touch "$work/blind"; expect 0 "windows not countable" relaunch; last relaunch HAND
echo 9 > "$work/prompts"; expect 1 "a prompt still counts" relaunch; last relaunch FAIL; : > "$work/prompts"; rm "$work/blind"
touch "$work/hang"; began=$SECONDS
expect 1 "a dead mount ends in time" relaunch; [ $((SECONDS - began)) -lt 20 ]; rm "$work/hang"
touch "$work/refused"; expect 0 "the service's own write check" relaunch; said "write check by the service"
echo '{ "components": { "nfs": "not verified" } }' > "$work/health"; expect 1 "nobody could write" relaunch
rm "$work/refused"; echo '{ "components": { "nfs": "ok" } }' > "$work/health"
chmod 500 "$work/volume"; [ "$(id -u)" = 0 ] || expect 1 "a volume that cannot be written is not back" relaunch; chmod 700 "$work/volume"
expect 0 "comes back" relaunch

# Nothing is ended on purpose while uploads wait, or without a quit.
printf '{ "enabled": true,\n "pending_files": 2 }' > "$work/spool"
expect 1 "uploads pending" service-kill; said "uploads still pending (2)"
: > "$work/spool"; expect 1 "no answer about uploads" service-kill; said "(unknown)"
echo '{ "enabled": false }' > "$work/spool"; expect 0 "no upload queue" quit; expect 0 "" relaunch
printf '{ "enabled": true,\n "pending_files": 0 }' > "$work/spool"
touch "$work/deaf"; expect 1 "the quit request does not arrive" quit; said "not measured"; last quit PASS; rm "$work/deaf"
touch "$work/stuck"; expect 1 "the app does not quit" quit; last quit FAIL; rm "$work/stuck"

# Updates: the kind of the previous build, and a service that must change.
expect 1 "the new app is missing" update "$work/none.app"
expect 1 "the same build" update "$work/R.app"; said "already installed"
expect 1 "a kept old service" update-mounted "$work/A.app"; last "update-mounted from a released build" FAIL
[ "$(cat "$work/JuiceMount.app/build")" = a1 ]
if find "$work/state" -name '*.app' | grep -q .; then echo "FAIL: an old copy that macOS can open"; exit 1; fi
rm -r "$work/JuiceMount.app"; cp -R "$work/R.app" "$work/JuiceMount.app"
echo 43 > "$work/open-pid"; expect 0 "from the released build" update-mounted "$work/A.app"; last "update-mounted from a released build" PASS
echo 44 > "$work/open-pid"; expect 0 "between new builds" update "$work/B.app"; last "update from a new build" PASS
echo 43 > "$work/open-pid"; expect 0 "mounted, between new builds" update-mounted "$work/A.app"; last "update-mounted from a new build" PASS
rm "$work/on"; expect 1 "update needs a mounted volume" update-mounted "$work/B.app"; said "not mounted"; touch "$work/on"
echo 44 > "$work/open-pid" # a hand-over that does not wait for the open file
expect 1 "the volume left an open file" update-open "$work/B.app"; last update-open FAIL; said "the open file went away"
echo 43 > "$work/pid"; echo 43 > "$work/open-pid"
( /bin/sleep 3; echo 44 > "$work/pid" ) & # the old service leaves after the file is closed
LIFECYCLE_LIMIT=5 LIFECYCLE_HOLD=1 expect 0 "waits for the open file" update-open "$work/A.app"; last update-open PASS
wait

# A crashed service. kill is a shell builtin, so the stand-in is a real process.
crash_target() { /bin/sleep 60 & echo $! > "$work/pid"; disown; }
crash_target; touch "$work/launchd"; LIFECYCLE_LIMIT=40 expect 0 "a killed service comes back" service-kill; last service-kill PASS
rm "$work/launchd"; crash_target; expect 1 "a killed service that nothing replaced" service-kill
echo 45 > "$work/pid"

# Restart and crash: only with sudo, and only when uploads are under way.
touch "$work/nosudo"; expect 1 "restart without sudo" restart; expect 1 "crash without sudo" crash; rm "$work/nosudo"
expect 0 "restart" restart; grep -qx "shutdown -r now" "$work/system"; [ -f "$work/agents/com.juicemount.lifecycle-check.plist" ]
touch "$work/on"; expect 0 "after the restart" after-login; last restart PASS
expect 0 "a later login does nothing" after-login
touch "$work/app" "$work/copying"; LIFECYCLE_LIMIT=40 expect 1 "crash" crash; grep -qx "reboot -n -q" "$work/system"
rm "$work/copying"; /bin/sleep 0.5 # the system is down: nothing copies any more
printf '{ "enabled": true,\n "pending_files": 0 }' > "$work/spool"
expect 0 "after the crash" after-login; last crash PASS; last "crash: uploads" PASS
expect 0 "arm" arm crash; printf '{ "enabled": true,\n "pending_files": 3 }' > "$work/spool"
expect 0 "uploads left" after-login; last "crash: uploads" HAND
printf '{ "enabled": true,\n "pending_files": 0 }' > "$work/spool"; expect 0 "" note "crash: uploads" PASS "menu names them"
expect 1 "nothing to upload" crash; said "no upload was under way"; [ ! -f "$work/state/pending" ]

# The after-login check runs from its plist, with nothing but its environment.
expect 0 "arm" arm logout
launchctl bootstrap gui "$work/agents/com.juicemount.lifecycle-check.plist"
for _ in $(seq 100); do [ -f "$work/state/pending" ] || break; /bin/sleep 0.1; done; /bin/sleep 1; last logout PASS

# The mount folder must survive a boot: without it, or with a password prompt, the row fails.
expect 0 "arm" arm restart; echo 9 > "$work/prompts"; expect 1 "a prompt after the restart" after-login; last restart FAIL
expect 0 "arm" arm restart; : > "$work/prompts"
rm "$work/on" "$work/app"; rm -rf "${work:?}/volume"
expect 1 "macOS removed the folder" after-login; last restart FAIL; grep -q "after: missing" "$work/state/folders.tsv"
mkdir "$work/volume"; touch "$work/on"; expect 0 "arm" arm restart; expect 0 "back again" after-login; last restart PASS; rm "$work/on"

# After the user's own Stop, one mounted moment after the login is a failure.
expect 1 "arm needs a known step" arm nonsense
touch "$work/on"; expect 1 "Stop comes first" arm stopped-restart; rm "$work/on"
expect 0 "arm" arm stopped-restart; touch "$work/on"; expect 1 "a stopped volume that came back" after-login; rm "$work/on"
expect 0 "arm" arm stopped-restart; expect 0 "a stopped volume stays away" after-login; last stopped-restart PASS
expect 0 "arm" arm stopped-logout; expect 0 "" after-login; last stopped-logout PASS
touch "$work/on"; expect 1 "install needs a Stop" install "$work/R.app"; rm "$work/on"
touch "$work/stopped"; expect 0 "install" install "$work/R.app"; [ "$(cat "$work/JuiceMount.app/build")" = r1 ]; rm "$work/stopped"
expect 1 "a note for an unknown step" note nonsense PASS "x"; expect 1 "a note without a result" note cancelled-prompt maybe "x"
expect 1 "a note without text" note cancelled-prompt PASS

# The verdict: a failed or missing row says no, a complete table says yes.
expect 1 "finish reports the failures" finish; said "a row failed"; said "MISSING cancelled-prompt"; said "DO NOT MERGE"
[ ! -e "$work/agents/com.juicemount.lifecycle-check.plist" ]
sed -i.bak "$(printf '/\tFAIL\t/d')" "$work/state/results.tsv"
expect 1 "still incomplete" finish; said "MISSING update from a released build"
expect 0 "" note cancelled-prompt PASS "each button worked"; expect 0 "" note kept-files PASS "named 1 file"
touch "$work/on" "$work/app"; echo 46 > "$work/open-pid"; expect 0 "from the released build" update "$work/A.app"
touch "$work/blind"; expect 0 "" relaunch; rm "$work/blind"
expect 1 "a HAND row needs a look" finish; said "LOOK    relaunch"
expect 0 "" note relaunch PASS "no window"; expect 0 "a complete table" finish
said "VERDICT: MERGE"
echo "PASS: lifecycle run script"
