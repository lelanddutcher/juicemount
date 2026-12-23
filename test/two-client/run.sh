#!/usr/bin/env bash
# run.sh — two JuiceMount clients of one volume: what one changes, the other
# must show. A minute or two after the build; TC_N=100 takes about ten.
#
#   run.sh                build, run every operation 10 times per kind of
#                         client, rename a folder of 10,000 files, restart
#                         client B and compare again, kill B while it applies
#                         such a rename and compare again, clean up
#   TC_N=100 TC_BIG=0     more cases, no large folder
#   TC_JM5=/path/to/jm5   test another build of the server (a before/after)
#   TC_ONLY=rename      one operation (see main.go)
#   TC_WORKERS=16         cases at the same time
#   TC_ENV="JM_X=1"       extra settings for both servers
#   TC_KILL=0             no kill
#   TC_WRITE=0            B only reads the files it has open. A write that runs
#                         while its file gets another name can still seal the
#                         old name until B starts anew, which fails a case
#   TC_KEEP=1             leave the containers up
#   TC_OUT=DIR            keep results.jsonl and both servers' logs there
#
# One Redis, one object store and one container with the clients, in a private
# Docker network; no port is published. The clients container holds two juicefs
# mounts (each its own session and caches) and one jm5 over each. The probe
# (main.go) prints one JSON line per operation. Exit 1: a check failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
NAME="jm-two-client-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.two-client.XXXXXX")"
OUT="${TC_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[two-client] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
# A user namespace of the container's own files: the log folder is ours.
clients() { docker exec "$NAME" "$@"; }

cleanup() {
  mkdir -p "$OUT"
  for c in a b; do docker exec "$NAME" sh -c "cat /var/jm/$c/jm5-run.log /var/jm/$c/jm5-killed.log /var/jm/$c/jm5.log 2>/dev/null" > "$OUT/jm5-$c.log" 2>/dev/null || true; done
  [ "${TC_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  docker exec "$NAME" sh -c 'pkill jm5; umount -l /mnt/a /mnt/b' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
TAGS=nosqlite,nomysql,nopg,notikv,nobadger,noetcd
if [ -n "${TC_JM5:-}" ]; then
  cp "$TC_JM5" "$WORK/bin/jm5"
else
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -tags "$TAGS" -o "$WORK/bin/jm5" ./cmd/jm5)
fi
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/two-client" ./test/two-client)
IMAGE="${TC_IMAGE:-jm-two-client:local}"
[ -n "${TC_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" -e MINIO_ROOT_USER=twoclient -e MINIO_ROOT_PASSWORD=twoclient-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
docker run -d --name "$NAME" --network "$NAME" --init --cap-add SYS_ADMIN --device /dev/fuse \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=twoclient -e SECRET_KEY=twoclient-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 0 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
clients juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }
for c in a b; do
  clients sh -c "mkdir -p /mnt/$c /var/jm/$c && juicefs mount -d '$META' /mnt/$c --cache-dir /var/jm/$c/cache --no-usage-report >/dev/null" \
    || die "client $c: the mount failed"
done

start() { # start CLIENT PORT: jm5 over the client's mount; prints its export path
  clients sh -c "cd /var/jm/$1 && : > jm5.log && HOME=/var/jm/$1 ${TC_ENV:-} JM_NET_FORCE_CLASS=${TC_CLASS:-medium} JM_SPOOL_ENABLE=1 \
    JM_SPOOL_DIR=/var/jm/$1/spool JM_SPOOL_SIZE_GB=1 nohup /bin2/jm5 --redis '$META' --fuse-path /mnt/$1 --no-fuse --no-mount \
    --listen 127.0.0.1:$2 --metrics-addr 127.0.0.1:$(($2 + 1)) --db /var/jm/$1/metadata.db >> jm5.log 2>&1 & echo \$! > /var/jm/$1/pid"
  local x
  for _ in $(seq 240); do
    x="$(clients sed -n 's/.*"export":"\(\/jm-[0-9a-f]*\)".*/\1/p' "/var/jm/$1/jm5.log" | head -n 1)"
    if [ -n "$x" ] && clients nc -z 127.0.0.1 "$2" 2>/dev/null \
      && clients grep -q 'keyspace push: subscribed' "/var/jm/$1/jm5.log"; then echo "$x"; return; fi
    sleep 0.25
  done
  clients tail -n 30 "/var/jm/$1/jm5.log" >&2
  die "client $1 did not start"
}

A="$(start a 21049)"
B="$(start b 22049)"
log "both clients are up; running"
began=$(date +%s)
ok=0
clients /bin2/two-client run -a 127.0.0.1:21049 -a-export "$A" -a-mount /mnt/a -b 127.0.0.1:22049 -b-export "$B" \
  -n "${TC_N:-10}" -workers "${TC_WORKERS:-16}" -big "${TC_BIG:-10000}" -only "${TC_ONLY:-}" -write="$([ "${TC_WRITE:-1}" = 0 ] && echo false || echo true)" -state /var/jm/state.json | tee "$OUT/results.jsonl" || ok=1
clients sh -c 'p=$(cat /var/jm/b/pid); kill "$p"; for i in $(seq 100); do kill -0 "$p" 2>/dev/null || exit 0; sleep 0.1; done; exit 1' \
  || die "client B did not stop"
clients cp /var/jm/b/jm5.log /var/jm/b/jm5-run.log
B="$(start b 22049)"
clients /bin2/two-client check -b 127.0.0.1:22049 -b-export "$B" -state /var/jm/state.json | tee -a "$OUT/results.jsonl" || ok=1
# A kill, not a stop, while B applies the rename of a large folder.
if [ "${TC_KILL:-1}" = 1 ] && [ "${TC_BIG:-10000}" != 0 ]; then
  clients /bin2/two-client kill -a 127.0.0.1:21049 -a-export "$A" -a-mount /mnt/a -b 127.0.0.1:22049 -b-export "$B" \
    -big "${TC_BIG:-10000}" -pid /var/jm/b/pid -state /var/jm/kill.json || die "the kill during a folder rename was not set up"
  if clients grep -q 'folder rename by another client applied.*kill/seq_v2' /var/jm/b/jm5.log; then
    log "the rename had ended before the kill: this run says nothing about it"; ok=1
  fi
  clients cp /var/jm/b/jm5.log /var/jm/b/jm5-killed.log
  B="$(start b 22049)"
  clients /bin2/two-client check -b 127.0.0.1:22049 -b-export "$B" -state /var/jm/kill.json -within 60s \
    | sed 's/after-restart/after-kill/' | tee -a "$OUT/results.jsonl" || ok=1
fi
log "checked in $(($(date +%s) - began)) s: $([ "$ok" = 0 ] && echo PASS || echo FAIL)"
exit "$ok"
