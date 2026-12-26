#!/usr/bin/env bash
# run.sh — one client saves files in the ways macOS programs do while its
# background feeds arrive late. See README.md.
#
#   run.sh                      build, 1,000 saves, check, restart, clean up
#   OS_NAMES=50 OS_SAVES=2      fewer files, fewer saves of each
#   OS_FEED=0s OS_REFRESH=0     without the late feed / the repeated refreshes
#   OS_REFUSE=5                 the server refuses about each 5th WRITE (see README.md)
#   OS_WAY=finder               one way to save (see main.go)
#   OS_JM5=/path/to/jm5         another build of the server (a before/after)
#   OS_ENV="JM_X=1"             extra settings for the server
#   OS_KEEP=1                   leave the containers up
#   OS_OUT=DIR                  keep the report and the server's log there
#
# One Redis, one object store and one container with the client, in a private
# Docker network; no port is published. Exit 1: a check failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
NAME="jm-own-saves-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.own-saves.XXXXXX")"
OUT="${OS_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[own-saves] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
client() { docker exec "$NAME" "$@"; }

cleanup() {
  mkdir -p "$OUT"
  docker exec "$NAME" sh -c 'cat /var/jm/a/jm5.log.* /var/jm/a/jm5.log 2>/dev/null' > "$OUT/jm5.log" 2>/dev/null || true
  [ "${OS_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  docker exec "$NAME" sh -c 'pkill jm5; umount -l /mnt/a /mnt/b' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
TAGS=nosqlite,nomysql,nopg,notikv,nobadger,noetcd
OVERLAY=()
if [ "${OS_REFUSE:-0}" != 0 ]; then
  # Two files of the nfs package differ in this build: one call more, and what it does.
  sed 's/^func (jfs \*juiceFS) AnnounceWrite(.*{$/&\n\tlabRefuse(jfs)/' "$ROOT/nfs/refused_write.go" > "$WORK/refused_write.go"
  grep -q labRefuse "$WORK/refused_write.go" || die "nfs/refused_write.go has no AnnounceWrite"
  printf '{"Replace":{"%s":"%s","%s":"%s"}}' "$ROOT/nfs/refused_write.go" "$WORK/refused_write.go" \
    "$ROOT/nfs/zz_lab_refuse.go" "$HERE/refuse/refuse.go" > "$WORK/overlay.json"
  TAGS="$TAGS,ownsaveslab" OVERLAY=(-overlay "$WORK/overlay.json")
fi
if [ -n "${OS_JM5:-}" ]; then
  cp "$OS_JM5" "$WORK/bin/jm5"
else
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath "${OVERLAY[@]}" -tags "$TAGS" -o "$WORK/bin/jm5" ./cmd/jm5)
fi
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/own-saves" ./test/own-saves)
IMAGE="${OS_IMAGE:-jm-own-saves:local}"
[ -n "${OS_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" -e MINIO_ROOT_USER=ownsaves -e MINIO_ROOT_PASSWORD=ownsaves-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
# The server's data is in memory: a save waits for the disk several times, and
# on a busy disk a call gets "try later" for longer than this client waits.
docker run -d --name "$NAME" --network "$NAME" --init --cap-add SYS_ADMIN --device /dev/fuse --tmpfs /var/jm:exec \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=ownsaves -e SECRET_KEY=ownsaves-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 0 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
client juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }
for c in a b; do
  client sh -c "mkdir -p /mnt/$c /var/jm/$c && juicefs mount -d '$META' /mnt/$c --cache-dir /var/jm/$c/cache --no-usage-report >/dev/null" \
    || die "mount $c failed"
done
docker exec -d "$NAME" /bin2/own-saves feed -listen 127.0.0.1:6380 -to "$NAME-redis:6379" -max "${OS_FEED:-3s}"

start() { # jm5 over mount a, reading Redis through the slow feed; prints its export path
  client sh -c "cd /var/jm/a && { [ ! -f jm5.log ] || mv jm5.log jm5.log.1; } && : > jm5.log && HOME=/var/jm/a JM_SPOOL_SWEEP_IDLE_SEC=1 JM_LAB_REFUSE=${OS_REFUSE:-0} ${OS_ENV:-} \
    JM_NET_FORCE_CLASS=${OS_CLASS:-medium} JM_SPOOL_ENABLE=1 JM_SPOOL_DIR=/var/jm/a/spool JM_SPOOL_SIZE_GB=4 \
    nohup /bin2/jm5 --redis redis://127.0.0.1:6380/1 --fuse-path /mnt/a --no-fuse --no-mount --log-level ${OS_LOG:-info} \
    --listen 127.0.0.1:21049 --metrics-addr 127.0.0.1:21050 --db /var/jm/a/metadata.db >> jm5.log 2>&1 & echo \$! > /var/jm/a/pid"
  local x
  for _ in $(seq 240); do
    x="$(client sed -n 's/.*"export":"\(\/jm-[0-9a-f]*\)".*/\1/p' /var/jm/a/jm5.log | head -n 1)"
    if [ -n "$x" ] && client nc -z 127.0.0.1 21049 2>/dev/null \
      && client grep -q 'keyspace push: subscribed' /var/jm/a/jm5.log; then echo "$x"; return; fi
    sleep 0.25
  done
  client tail -n 30 /var/jm/a/jm5.log >&2
  die "the server did not start"
}

X="$(start)"
REFRESH=()
[ "${OS_REFRESH:-100ms}" = 0 ] || REFRESH=(-meta "$NAME-redis:6379" -refresh "${OS_REFRESH:-100ms}")
log "running"
ok=0
client env HOME=/var/jm/a /bin2/own-saves run -export "$X" -mount /mnt/b -idle 1s -names "${OS_NAMES:-200}" -saves "${OS_SAVES:-5}" \
  -workers "${OS_WORKERS:-16}" -seed "${OS_SEED:-1}" -only "${OS_WAY:-}" \
  -log /var/jm/a/jm5.log -refuses="$([ "${OS_REFUSE:-0}" = 0 ] && echo false || echo true)" "${REFRESH[@]}" | tee "$OUT/report.json" || ok=1
log "$([ "$ok" = 0 ] && echo PASS || echo FAIL)"
exit "$ok"
