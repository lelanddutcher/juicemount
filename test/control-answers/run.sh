#!/usr/bin/env bash
# run.sh — does each exchange with juicefs get its own answer? See README.md.
#
#   run.sh                     all parts (about 3 minutes)
#   CA_PARTS="probe threads files large"   some of them ("none": only build and mount)
#   CA_STANDIN=0               juicefs as it is on Linux, without the macOS stand-in
#   CA_TREE=/path              another tree of this repository (a before/after)
#   CA_PROBE="--plain -n 50"   arguments for probe.py
#   CA_HOLD=50ms CA_FILES=12000   part "files": how long a child has the descriptor, and how many files
#   CA_HOLD=none               parts "threads" and "files" without children, to measure the speed
#   CA_OUT=DIR                 keep the output there
#   CA_BIN=DIR                 keep the built programs there, and use them if they are there already
#
# One Redis and one container that shares its network; no port is published.
# Exit 1: a check failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TREE="$(cd "${CA_TREE:-$HERE/../..}" && pwd)"
NAME="jm-control-answers-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.control-answers.XXXXXX")"
OUT="${CA_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
IMAGE="${CA_IMAGE:-jm-control-answers:local}"
META=redis://127.0.0.1:6379/1
TAGS=nogateway,nowebdav,nocos,nobos,nohdfs,noibmcos,noobs,nooss,noqingstor,nosftp,noswift,noazure,nogs,noufile,nob2,nonfs,nodragonfly,nosqlite,nomysql,nopg,notikv,nobadger,noetcd

log() { printf '[control-answers] %s\n' "$*" >&2; }
client() { docker exec "$NAME" "$@"; }
cleanup() {
  docker exec "$NAME" cat /var/jm/juicefs.log > "$OUT/juicefs.log" 2>/dev/null || true
  docker exec "$NAME" umount -l /mnt/jfs >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT
mkdir -p "$WORK/bin" "$WORK/overlay" "$OUT"
chmod 755 "$WORK" "$WORK/bin"

if [ -n "${CA_BIN:-}" ] && [ -x "$CA_BIN/juicefs" ] && [ -x "$CA_BIN/nfs.test" ]; then
  cp "$CA_BIN/juicefs" "$CA_BIN/nfs.test" "$WORK/bin/"
else
  OVERLAY=()
  [ "${CA_STANDIN:-1}" = 0 ] || OVERLAY=(-overlay "$(python3 -I "$HERE/standin/overlay.py" "$TREE/third_party/juicefs" "$WORK/overlay")")
  (cd "$TREE/third_party/juicefs" && CGO_ENABLED=1 go build -trimpath "${OVERLAY[@]}" -tags "$TAGS" \
    -ldflags "$(sed -n 's/^ *"ldflags": "\(.*\)",*$/\1/p' SOURCE.json) -linkmode external -extldflags -static" -o "$WORK/bin/juicefs" . 2> "$WORK/build.log") \
    || { cat "$WORK/build.log" >&2; exit 2; }
  (cd "$TREE" && CGO_ENABLED=1 go test -c -trimpath -ldflags "-linkmode external -extldflags -static" -o "$WORK/bin/nfs.test" ./nfs 2> "$WORK/build.log") \
    || { cat "$WORK/build.log" >&2; exit 2; }
  [ -z "${CA_BIN:-}" ] || { mkdir -p "$CA_BIN" && cp "$WORK/bin/juicefs" "$WORK/bin/nfs.test" "$CA_BIN/"; }
fi
cp "$HERE/probe.py" "$WORK/bin/"
[ -n "${CA_IMAGE:-}" ] || printf 'FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f\nRUN apk add --no-cache python3 fuse3 coreutils\n' \
  | docker build -q -t "$IMAGE" - >/dev/null

docker run -d --name "$NAME-redis" --tmpfs /data "$REDIS_IMAGE" redis-server --save '' --appendonly no >/dev/null
docker run -d --name "$NAME" --network "container:$NAME-redis" --init --cap-add SYS_ADMIN --device /dev/fuse --tmpfs /var/jm:exec \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" -e TMPDIR=/var/jm -w /var/jm --entrypoint sleep "$IMAGE" infinity >/dev/null
for _ in $(seq 60); do
  client /bin2/juicefs format --storage file --bucket /var/jm/objects --trash-days 0 "$META" lab > "$WORK/format.log" 2>&1 && break
  sleep 0.5
done
client sh -c "mkdir -p /mnt/jfs && /bin2/juicefs mount -d '$META' /mnt/jfs --cache-dir /var/jm/cache --log /var/jm/juicefs.log --no-usage-report" > "$WORK/mount.log" 2>&1 \
  || { cat "$WORK/format.log" "$WORK/mount.log" >&2; exit 2; }

ok=0
for part in ${CA_PARTS:-probe threads files large}; do
  log "$part"
  # shellcheck disable=SC2086 # CA_PROBE is a list of arguments
  case "$part" in
    probe) client python3 -I /bin2/probe.py ${CA_PROBE:-} /mnt/jfs probe 2>&1 | tee "$OUT/probe.txt" || ok=1 ;;
    threads) client env JM_TEST_CONTROL_MOUNT=/mnt/jfs JM_TEST_CONTROL_EXCHANGES="${CA_EXCHANGES:-10000}" JM_TEST_CONTROL_HOLD="${CA_HOLD:-50ms}" \
      /bin2/nfs.test -test.v -test.run '^TestControlLiveThreads' > "$OUT/threads.txt" 2>&1 || ok=1
      grep -a 'THREADS\|^---\|no answer\|asked for' "$OUT/threads.txt" || true ;;
    files) client env JM_TEST_CONTROL_MOUNT=/mnt/jfs JM_TEST_CONTROL_FILES="${CA_FILES:-12000}" JM_TEST_CONTROL_HOLD="${CA_HOLD:-50ms}" \
      /bin2/nfs.test -test.v -test.run '^TestControlLiveSmall' > "$OUT/files.txt" 2>&1 || ok=1
      grep -a 'FILES\|^---' "$OUT/files.txt" || true ;;
    large) client env JM_TEST_CONTROL_MOUNT=/mnt/jfs JM_TEST_CONTROL_HOLD="${CA_HOLD:-50ms}" \
      /bin2/nfs.test -test.v -test.run '^TestControlLive(Large|Parts)' > "$OUT/large.txt" 2>&1 || ok=1
      grep -a 'LARGE\|PARTS\|^ *---' "$OUT/large.txt" || true ;;
    none) ;;
    *) log "no part $part"; exit 2 ;;
  esac
done
log "$([ "$ok" = 0 ] && echo PASS || echo FAIL)"
exit "$ok"
