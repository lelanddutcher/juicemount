#!/bin/bash
# Zero-password isolated Mac harness: build -> mount -> I/O -> teardown.
# See README.md. Never touches /Applications, /Volumes, launchctl, SMAppService,
# the Keychain or sudo. Needs macOS, redis-server and python3.
set -u -o pipefail

usage() { sed -n '2,3p' "$0" | sed 's/^# \?//'; echo "Usage: $0 [--build] [--build-dir DIR] [--iso-root DIR] [--volume-name NAME] [--no-isolation-negative-test]"; }

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
BUILD=0; BUILD_DIR="$HOME/jm-test-build"; ISO="$HOME/jm-iso"; VOLNAME=""; NEGATIVE=1
REDIS_PORT="${JM_ISO_REDIS_PORT:-21379}"; NFS_PORT="${JM_ISO_NFS_PORT:-21049}"
METRICS_PORT="${JM_ISO_METRICS_PORT:-21050}"; FUSE_METRICS_PORT="${JM_ISO_FUSE_METRICS_PORT:-21568}"
while [ $# -gt 0 ]; do
    case "$1" in
        --build) BUILD=1 ;;
        --build-dir) BUILD_DIR="${2:?--build-dir needs a value}"; shift ;;
        --iso-root) ISO="${2:?--iso-root needs a value}"; shift ;;
        --volume-name) VOLNAME="${2:?--volume-name needs a value}"; shift ;;
        --no-isolation-negative-test) NEGATIVE=0 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift
done

die() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "== $*"; }
[ "$(uname -s)" = Darwin ] || die "macOS only"
for tool in redis-server python3 shasum curl pgrep; do command -v "$tool" >/dev/null || die "missing tool: $tool"; done
case "$ISO" in /*) ;; *) die "--iso-root must be absolute" ;; esac
ISO="${ISO%/}"
case "$ISO" in ""|/|/tmp|/tmp/*|/private/tmp|/private/tmp/*|/var/tmp|/var/tmp/*|/Applications|/Applications/*|/Volumes|/Volumes/*|"$HOME"|"$HOME/Library"|"$HOME/Library/"*|"$HOME/.juicemount"*|"$HOME/.juicefs"*)
    die "unsafe --iso-root: $ISO" ;; esac
[ $((${#ISO} + 7)) -le 103 ] || die "--iso-root too long: $ISO/s.sock must be <= 103 bytes"
APP="$BUILD_DIR/JuiceMount.app"
PLIST="$APP/Contents/Info.plist"
GUI_BIN="$APP/Contents/MacOS/JuiceMount"
SERVICE_BIN="${SERVICE_BIN:-$APP/Contents/MacOS/juicemount-service}"
JUICEFS_BIN="${JUICEFS_BIN:-$APP/Contents/MacOS/juicefs}"
SELF_CMD="$(ps -o command= -p $$)"
# This script's ancestors (a wrapper shell may also name $ISO) are never orphans.
ANCESTORS=" $$"; p=$$
while [ "${p:-0}" -gt 1 ]; do p="$(ps -o ppid= -p "$p" 2>/dev/null | tr -d ' ')"; ANCESTORS="$ANCESTORS $p"; done
SERVICE_PID=""; REDIS_PID=""; CLEANUP_DONE=0; CLEANUP_PROBLEMS=0

# Processes whose command line names the isolation root, excluding this script
# and its subshells (their command line is ours).
orphans() {
    local pid
    for pid in $(pgrep -f -- "$ISO" 2>/dev/null); do
        case "$ANCESTORS " in *" $pid "*) continue ;; esac
        [ "$(ps -o command= -p "$pid" 2>/dev/null)" = "$SELF_CMD" ] && continue
        kill -0 "$pid" 2>/dev/null && echo "$pid"
    done
}
volume_mounted() { mount | grep -F " on $ISO/volume " >/dev/null; }
# Poll COND (a function) up to N tenths of a second.
poll() { local n="$1"; shift; while [ "$n" -gt 0 ]; do "$@" && return 0; sleep 0.1; n=$((n - 1)); done; return 1; }
wait_gone() { ! kill -0 "$1" 2>/dev/null; }
no_orphans() { [ -z "$(orphans)" ]; }
not_mounted() { ! volume_mounted; }

FRAME_PY='
import json, socket, struct, sys
sock_path, build, method, timeout = sys.argv[1:5]
strings = sys.argv[5:]
s = socket.socket(socket.AF_UNIX); s.settimeout(float(timeout)); s.connect(sock_path)
body = json.dumps({"version": 1, "method": method, "build": build, "strings": strings, "ints": []}).encode()
s.sendall(struct.pack(">I", len(body)) + body)
def read(n):
    b = b""
    while len(b) < n:
        c = s.recv(n - len(b))
        if not c: raise SystemExit("connection closed before reply")
        b += c
    return b
r = json.loads(read(struct.unpack(">I", read(4))[0]))
if r.get("error"): raise SystemExit("service error: " + r["error"])
print("%s|%s" % (r.get("int", 0), r.get("text", "")))
'
call() { python3 -I -c "$FRAME_PY" "$ISO/s.sock" "$COMMIT" "$1" "$2" "${@:3}"; }

cleanup() {
    local rc=$?
    [ "$CLEANUP_DONE" = 1 ] && return
    CLEANUP_DONE=1; trap - EXIT
    step "teardown"
    if [ -n "$SERVICE_PID" ] && kill -0 "$SERVICE_PID" 2>/dev/null; then
        call shutdown 60 >/dev/null 2>&1 || true
        poll 600 wait_gone "$SERVICE_PID" || { kill "$SERVICE_PID" 2>/dev/null; poll 100 wait_gone "$SERVICE_PID" || kill -9 "$SERVICE_PID" 2>/dev/null; }
    fi
    if volume_mounted; then
        umount "$ISO/volume" 2>/dev/null || diskutil unmount force "$ISO/volume" >/dev/null 2>&1 || true
        poll 100 not_mounted
    fi
    if [ -n "$REDIS_PID" ] && kill -0 "$REDIS_PID" 2>/dev/null; then
        kill "$REDIS_PID" 2>/dev/null; poll 100 wait_gone "$REDIS_PID" || kill -9 "$REDIS_PID" 2>/dev/null
    fi
    poll 200 no_orphans || {
        echo "WARN: processes still name $ISO; terminating" >&2
        orphans | xargs kill 2>/dev/null; poll 50 no_orphans || { orphans | xargs kill -9 2>/dev/null; poll 30 no_orphans; }
    }
    if ! no_orphans; then echo "FAIL: orphan processes remain:" >&2; orphans | xargs ps -o pid=,command= -p >&2; CLEANUP_PROBLEMS=1; fi
    if volume_mounted; then echo "FAIL: $ISO/volume is still mounted" >&2; CLEANUP_PROBLEMS=1; fi
    [ "$CLEANUP_PROBLEMS" = 1 ] && [ "$rc" = 0 ] && rc=3
    [ "$rc" = 0 ] && echo "RESULT: PASS" || echo "RESULT: FAIL (exit $rc); logs in $ISO/logs" >&2
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

if [ "$BUILD" = 1 ]; then
    step "build isolated ad-hoc bundle in $BUILD_DIR"
    COMMIT="${JM_COMMIT:-$(git -C "$REPO" rev-parse HEAD)}"
    if [ -z "${SDKROOT:-}" ]; then
        # A Command Line Tools SDK newer than 26.5 can break the pinned build.
        sdk265=/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk
        default_ver="$(xcrun --show-sdk-version 2>/dev/null || true)"
        if [ -d "$sdk265" ] && [ -n "$default_ver" ] && [ "$default_ver" != 26.5 ] &&
           [ "$(printf '%s\n26.5\n' "$default_ver" | sort -V | tail -1)" = "$default_ver" ]; then
            export SDKROOT="$sdk265"; echo "using SDKROOT=$SDKROOT"
        fi
    fi
    (cd "$REPO" && JM_ADHOC=1 JM_QUICK=1 JM_REQUIRE_ISOLATION=1 JM_BUILD_DIR="$BUILD_DIR" JM_COMMIT="$COMMIT" ./scripts/build-app.sh --release) || die "build failed"
fi
[ -x "$SERVICE_BIN" ] && [ -x "$JUICEFS_BIN" ] || die "no bundle at $APP (run with --build, or set --build-dir)"
COMMIT="${JM_COMMIT:-$(/usr/libexec/PlistBuddy -c 'Print :JMBuildCommit' "$PLIST" 2>/dev/null || git -C "$REPO" rev-parse HEAD)}"
REQUIRED="$(/usr/libexec/PlistBuddy -c 'Print :JMRequireIsolation' "$PLIST" 2>/dev/null || true)"

step "preflight ($ISO, commit ${COMMIT:0:12})"
if mount | grep -F "$ISO" >/dev/null; then die "a mount under $ISO already exists"; fi
no_orphans || die "processes already name $ISO"
umask 077
for d in "" tmp data logs spool fuse-internal volume .juicefs .juicefs/cache .juicemount Library Library/Logs \
         Library/Logs/JuiceMount Library/Logs/JuiceMount/stall-dumps mount-transactions objstore redis; do
    mkdir -p "$ISO/$d" && chmod 700 "$ISO/$d" || die "cannot create $ISO/$d"
done

if [ "$NEGATIVE" = 1 ] && [ "$REQUIRED" = true ]; then
    step "negative test: bundle must refuse to start without isolation"
    ( env -i HOME="$HOME" USER="$USER" PATH="$PATH" "$GUI_BIN" >"$ISO/logs/neg-gui.out" 2>&1; echo $? >"$ISO/logs/neg-gui.rc" ) &
    neg=$!
    poll 100 wait_gone "$neg" || { pkill -9 -P "$neg" 2>/dev/null; kill -9 "$neg" 2>/dev/null; die "GUI binary without isolation did not exit within 10 s"; }
    [ "$(cat "$ISO/logs/neg-gui.rc")" = 78 ] || die "GUI binary without isolation exited $(cat "$ISO/logs/neg-gui.rc"), want 78"
    env -i HOME="$HOME" USER="$USER" PATH="$PATH" "$SERVICE_BIN" --serve >"$ISO/logs/neg-service.out" 2>&1 && die "service without isolation started"
    [ ! -e "$ISO/s.sock" ] && ! volume_mounted || die "refused bundle left a socket or mount"
    echo "ok: GUI exit 78, service refused, no socket or mount"
elif [ "$NEGATIVE" = 1 ]; then
    echo "skip negative test: bundle does not carry JMRequireIsolation=true"
fi

printf 'JuiceMount isolated state v1\n' >"$ISO/.juicemount-isolated-v1"; chmod 600 "$ISO/.juicemount-isolated-v1"

step "scratch Redis on 127.0.0.1:$REDIS_PORT and volume"
redis-server --bind 127.0.0.1 --port "$REDIS_PORT" --save "" --appendonly no --notify-keyspace-events AKE \
    --dir "$ISO/redis" >"$ISO/logs/redis.log" 2>&1 &
REDIS_PID=$!
redis_up() { kill -0 "$REDIS_PID" 2>/dev/null && (exec 3<>"/dev/tcp/127.0.0.1/$REDIS_PORT") 2>/dev/null; }
poll 100 redis_up || die "redis did not start (port $REDIS_PORT busy?)"
# `format` rejects --no-usage-report; it only needs the scratch store.
env HOME="$HOME" TMPDIR="$ISO/tmp" "$JUICEFS_BIN" format --storage file --bucket "$ISO/objstore" \
    "redis://127.0.0.1:$REDIS_PORT/1" jm-iso-vol >"$ISO/logs/format.log" 2>&1 || die "juicefs format failed (see $ISO/logs/format.log)"

step "start service"
env -i HOME="$HOME" USER="$USER" LOGNAME="${LOGNAME:-$USER}" PATH="$PATH" TMPDIR="$ISO/tmp" \
    JM_APP_ISOLATION=1 JM_APP_ISOLATION_ROOT="$ISO" JM_APP_ISOLATION_FUSE_METRICS_ADDR="127.0.0.1:$FUSE_METRICS_PORT" \
    "$SERVICE_BIN" --serve >"$ISO/logs/service.out" 2>&1 &
SERVICE_PID=$!
sock_up() { kill -0 "$SERVICE_PID" 2>/dev/null && [ -S "$ISO/s.sock" ]; }
poll 100 sock_up || die "service did not open $ISO/s.sock (see $ISO/logs/service.out)"
ready="$(call ready 5)" || die "ready call: $ready"
[ "${ready%%|*}" = 1 ] || die "service not ready: $ready"
CFG="$(python3 -I -c '
import json, sys
iso, redis, nfs, metrics, fuse, name = sys.argv[1:7]
cfg = {"redis_url": "redis://127.0.0.1:%s/1" % redis, "fuse_path": iso + "/fuse-internal", "mount_point": iso + "/volume",
       "listen_addr": "127.0.0.1:" + nfs, "db_path": iso + "/data/metadata.db", "cache_size": "1G",
       "metrics_addr": "127.0.0.1:" + metrics, "log_file": iso + "/logs/juicemount.log", "log_level": "info",
       "spool_dir": iso + "/spool", "fuse_metrics_addr": "127.0.0.1:" + fuse, "spool_enable": False}
if name: cfg["volume_name"] = name
print(json.dumps(cfg))' "$ISO" "$REDIS_PORT" "$NFS_PORT" "$METRICS_PORT" "$FUSE_METRICS_PORT" "$VOLNAME")"
started="$(call start 240 "$CFG")" || die "start: $started"
case "$started" in *"|error"*) die "start: $started" ;; esac
echo "start: $started"

step "mount, health, I/O"
poll 150 volume_mounted || die "no mount on $ISO/volume within 15 s"
curl -fsS --max-time 5 "http://127.0.0.1:$METRICS_PORT/health" >"$ISO/logs/health.json" || die "health check failed"
echo "health: $(head -c 200 "$ISO/logs/health.json")"
VOL="$ISO/volume"
vname="$(osascript -l JavaScript -e 'ObjC.import("Foundation"); function run(a){var r=Ref(); $.NSURL.fileURLWithPath(a[0]).getResourceValueForKeyError(r,$.NSURLVolumeNameKey,null); return ObjC.unwrap(r[0]);}' "$VOL" 2>/dev/null || true)"
echo "NSURLVolumeNameKey: ${vname:-<unavailable>}"
if [ -n "$VOLNAME" ]; then
    want="$(printf '%s' "$VOLNAME" | tr -d '/' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')"
    [ "$vname" = "$want" ] || die "NSURLVolumeNameKey is '$vname', want '$want'"
fi
wsum="$(python3 -I -c '
import hashlib, os, sys
data = os.urandom(4 * 1024 * 1024 + 4097)
with open(sys.argv[1], "wb") as f:
    f.write(data); f.flush(); os.fsync(f.fileno())
print(hashlib.sha256(data).hexdigest())' "$VOL/io-test.bin")" || die "write+fsync failed"
rsum="$(shasum -a 256 "$VOL/io-test.bin" | cut -d' ' -f1)"
[ "$rsum" = "$wsum" ] || die "read-back SHA-256 differs: wrote $wsum read $rsum"
mv "$VOL/io-test.bin" "$VOL/io-renamed.bin" || die "rename failed"
[ "$(shasum -a 256 "$VOL/io-renamed.bin" | cut -d' ' -f1)" = "$wsum" ] || die "SHA-256 differs after rename"
rm "$VOL/io-renamed.bin" && [ ! -e "$VOL/io-renamed.bin" ] || die "unlink failed"
echo "ok: 4 MiB write+fsync, read-back, rename and unlink all match ($wsum)"
exit 0
