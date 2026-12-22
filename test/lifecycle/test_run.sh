#!/bin/bash
# shellcheck disable=SC2016 # the stand-ins expand their own variables
# Checks run.sh's own judgement with stand-in commands. No Mac, no JuiceMount.
set -eu
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/volume" "$work/JuiceMount.app"
export PATH="$work/bin:$PATH" LIFECYCLE_STATE="$work/state" LIFECYCLE_AGENTS="$work/agents" LIFECYCLE_LIMIT=1 WORK="$work"
stub() { printf '#!/bin/bash\n%s\n' "$2" > "$work/bin/$1"; chmod +x "$work/bin/$1"; }
stub mount '[ ! -f "$WORK/on" ] || echo "127.0.0.1:/jm on $WORK/volume (nfs)"'
stub osascript 'case "$*" in *quit*) rm -f "$WORK/on" ;; *) [ ! -f "$WORK/denied" ] || exit 1; cat "$WORK/windows" ;; esac'
stub open 'touch "$WORK/on"'
stub pgrep 'case "$*" in *juicemount-service*) echo 42 ;; *) exit 1 ;; esac'
run() { "$here/run.sh" "$@" >"$work/out" 2>&1; }
expect() { # <0|1> <what> <args...>
    local want="$1" what="$2" got=0; shift 2
    run "$@" || got=1
    [ "$got" = "$want" ] || { echo "FAIL: $what"; cat "$work/out"; exit 1; }
}
echo 0 > "$work/windows"
expect 1 "needs begin" quit
expect 0 "begin" begin "$work/volume" "$work/JuiceMount.app"
expect 1 "not mounted in time" start
expect 0 "comes back" relaunch
expect 0 "quit releases" quit
touch "$work/on"; echo 1 > "$work/windows"
expect 1 "an alert is a failure" start
echo 0 > "$work/windows"; touch "$work/denied"
expect 1 "unknown alerts are not zero" start
rm "$work/denied"
chmod 500 "$work/volume"
[ "$(id -u)" = 0 ] || expect 1 "a volume that cannot be written is not back" start
chmod 700 "$work/volume"
stub ditto 'cp -R "$1" "$2"'
stub pgrep 'case "$*" in *juicemount-service*) cat "$WORK/pid" ;; *) exit 1 ;; esac'
mkdir -p "$work/new.app"; echo new > "$work/new.app/build"; echo 42 > "$work/pid"
expect 1 "an update that keeps the old service" update "$work/new.app"
stub open 'touch "$WORK/on"; echo 43 > "$WORK/pid"'
expect 0 "update" update "$work/new.app"
[ -f "$work/JuiceMount.app/build" ]
# The previous service still holds the volume when the app is replaced.
stub pkill 'exit 0'
echo 43 > "$work/pid"
expect 1 "an update over a mounted volume that keeps the old service" update-mounted "$work/new.app"
grep -q "^update-mounted	.*FAIL$" "$work/state/results.tsv"
stub open 'touch "$WORK/on"; echo 44 > "$WORK/pid"'
expect 0 "update over a mounted volume" update-mounted "$work/new.app"
rm "$work/on"
expect 1 "update-mounted needs a mounted volume" update-mounted "$work/new.app"
# A crashed service: launchd starts another one. kill is a shell builtin, so
# the stand-in process is a real one.
crash() { sleep 60 & echo $! > "$work/pid"; }
crash; touch "$work/on"
expect 1 "a killed service that nothing replaced" service-kill
crash
stub pgrep 'case "$*" in *juicemount-service*) p=$(cat "$WORK/pid"); kill -0 $p 2>/dev/null && echo $p || echo 45 ;; *) exit 1 ;; esac'
expect 0 "a killed service comes back" service-kill
expect 1 "arm needs a known step" arm nonsense
# After the user's own Stop, one mounted moment after the login is a failure.
expect 0 "arm" arm stopped-restart
expect 1 "a stopped volume that came back" after-login
rm "$work/on"
expect 0 "stopped" stopped
expect 0 "arm" arm stopped-restart
expect 0 "a stopped volume stays away" after-login
grep -q "^stopped-restart	off	.*PASS$" "$work/state/results.tsv"
touch "$work/on"
expect 0 "arm" arm power-off
[ -f "$work/agents/com.juicemount.lifecycle-check.plist" ]
expect 0 "after login" after-login
grep -q "^power-off	mounted	.*PASS$" "$work/state/results.tsv"
expect 1 "finish reports the failures" finish
[ ! -e "$work/agents/com.juicemount.lifecycle-check.plist" ]
echo "PASS: lifecycle run script"
