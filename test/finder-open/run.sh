#!/usr/bin/env bash
# run.sh — where does the time go when Finder opens a large folder?
#
#   run.sh                    build, then for each case 5 new folders of 5,000
#                             clips: open, open again, open after a new mount.
#                             Cases: names only and "each file read once",
#                             quiet and loaded. Then a teammate's changes.
#                             About 40 minutes on a busy machine.
#   FO_FILES=50000            a larger folder
#   FO_RUNS=5                 folders per case
#   FO_HEADS="1"              only the case in which each file is read once
#   FO_LOADED=0               no loaded cases
#   FO_QUIET=0                no quiet cases
#   FO_JM5=/path/to/jm5       another build of the server
#   FO_BEFORE=/path/to/jm5    a before and an after in one lab: this build
#                             serves a third mount, and the openings of the
#                             two builds alternate, so both meet the same
#                             machine. The lines are named "before" and "after".
#   FO_ENV="JM_X=1"           extra settings for both servers
#   FO_LISTING=readdirplus    list as a mount without nordirplus does
#   FO_ONLY=open|peer         one part
#   FO_KEEP=1                 leave the containers up
#   FO_OUT=DIR                keep results.jsonl and the servers' logs there
#
# One Redis, one object store and one container with the clients, in a private
# Docker network; no port is published. The clients container holds two juicefs
# mounts of one volume (each its own session and caches) and one jm5 over each:
# A is the editor's Mac, B a teammate. Every opening uses a folder that A's
# server was never asked about. results.jsonl has one line per opening,
# summary.md the medians. Exit 1: a check failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
NAME="${FO_NAME:-jm-finder-open-$$}"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.finder-open.XXXXXX")"
OUT="${FO_OUT:-$WORK/out}"
FILES="${FO_FILES:-5000}"
RUNS="${FO_RUNS:-5}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[finder-open] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
clients() { docker exec "$NAME" "$@"; }

cleanup() {
  mkdir -p "$OUT"
  for c in a b c; do docker exec "$NAME" cat "/var/jm/$c/jm5.log" > "$OUT/jm5-$c.log" 2>/dev/null || true; done
  [ "${FO_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  docker exec "$NAME" sh -c 'pkill jm5; pkill finder-open; umount -l /mnt/a /mnt/b /mnt/c' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
TAGS=nosqlite,nomysql,nopg,notikv,nobadger,noetcd
if [ -n "${FO_JM5:-}" ]; then
  cp "$FO_JM5" "$WORK/bin/jm5"
else
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -tags "$TAGS" -o "$WORK/bin/jm5" ./cmd/jm5)
fi
MOUNTS="a b"; ARMS="a"
if [ -n "${FO_BEFORE:-}" ]; then cp "$FO_BEFORE" "$WORK/bin/jm5-before"; MOUNTS="a b c"; ARMS="c a"; fi
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -tags "$TAGS" -o "$WORK/bin/finder-open" ./test/finder-open)
IMAGE="${FO_IMAGE:-jm-finder-open:local}"
[ -n "${FO_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" -e MINIO_ROOT_USER=finderopen -e MINIO_ROOT_PASSWORD=finderopen-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
# The servers' state is in memory: on a busy disk one database write can take
# seconds, and that would measure the disk.
docker run -d --name "$NAME" --network "$NAME" --init --cap-add SYS_ADMIN --device /dev/fuse \
  --security-opt apparmor:unconfined --tmpfs /var/jm:exec,size=40g -v "$WORK/bin:/bin2:ro" \
  --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=finderopen -e SECRET_KEY=finderopen-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 0 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
clients juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }
for c in $MOUNTS; do
  clients sh -c "mkdir -p /mnt/$c /var/jm/$c && juicefs mount -d '$META' /mnt/$c --cache-dir /var/jm/$c/cache --no-usage-report >/dev/null" \
    || die "client $c: the mount failed"
done

start() { # start CLIENT PORT [BINARY]: jm5 over the client's mount; prints its export path
  clients sh -c "cd /var/jm/$1 && : > jm5.log && HOME=/var/jm/$1 ${FO_ENV:-} JM_NET_FORCE_CLASS=${FO_CLASS:-fast} JM_SPOOL_ENABLE=1 \
    JM_SPOOL_DIR=/var/jm/$1/spool JM_SPOOL_SIZE_GB=1 nohup /bin2/${3:-jm5} --redis '$META' --fuse-path /mnt/$1 --no-fuse --no-mount \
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
echo "$A" > "$WORK/export-a"; echo "$B" > "$WORK/export-b"
C=""
[ -z "${FO_BEFORE:-}" ] || C="$(start c 23049 jm5-before)"
log "the servers are up"
port() { case "$1" in a) echo 21049 ;; c) echo 23049 ;; esac; }
xport() { case "$1" in a) echo "$A" ;; c) echo "$C" ;; esac; }
arm() { # the name of a build in the labels
  if [ -z "${FO_BEFORE:-}" ]; then echo "${FO_LABEL:-}"; elif [ "$1" = c ]; then echo before; else echo after; fi
}
settled() { # the servers hear of new files through the volume's change feed, as
  # a Mac does that was running while a teammate copied them in.
  local c
  for c in $ARMS; do
    clients /bin2/finder-open settle -metrics "http://127.0.0.1:$(($(port "$c") + 1))/metrics" || die "$c: the change feed did not come to rest"
  done
}

ok=0
folders() { # folders CASE HEADS: for each build RUNS new folders, made by the teammate
  local i c
  for i in $(seq "$RUNS"); do
    for c in $ARMS; do
      clients /bin2/finder-open fill -root /mnt/b -dir "clips-$1-$2-$c-$i" -n "$FILES" -sidecars "${FO_SIDECARS:-100}" -size "${FO_SIZE:-4096}"
    done
  done
  settled
}
openings() { # openings CASE HEADS: one opening of each folder; the builds take turns to go first
  local i c order name heads=""
  [ "$2" = 1 ] && heads="-read-heads"
  for i in $(seq "$RUNS"); do
    order="$ARMS"
    [ $((i % 2)) = 0 ] && order="$(echo "$ARMS" | awk '{for (k = NF; k > 0; k--) printf "%s ", $k}')"
    for c in $order; do
      name="$(arm "$c")"
      clients /bin2/finder-open open -addr "127.0.0.1:$(port "$c")" -export "$(xport "$c")" -dir "clips-$1-$2-$c-$i" \
        -listing "${FO_LISTING:-readdir}" $heads -remount -metrics "http://127.0.0.1:$(($(port "$c") + 1))/metrics" \
        -label "${name:+$name, }$1, $([ "$2" = 1 ] && echo 'each file read once' || echo 'names only')" \
        2>>"$OUT/tables.txt" | tee -a "$OUT/results.jsonl" >/dev/null || ok=1
    done
  done
}

case "${FO_ONLY:-all}" in all|open)
  if [ "${FO_QUIET:-1}" = 1 ]; then
    for heads in ${FO_HEADS:-0 1}; do folders quiet "$heads"; openings quiet "$heads"; done
  fi
  if [ "${FO_LOADED:-1}" = 1 ]; then
    # Loaded: a second program reads one large file over and over through A,
    # and the teammate keeps making and deleting files in another folder. The
    # folders are made first: the change feed never rests under this load.
    for heads in ${FO_HEADS:-0 1}; do folders loaded "$heads"; done
    for c in $ARMS; do
      docker exec -d "$NAME" /bin2/finder-open load -addr "127.0.0.1:$(port "$c")" -export "$(xport "$c")" -root /mnt/b
    done
    sleep 5
    for heads in ${FO_HEADS:-0 1}; do openings loaded "$heads"; done
    clients sh -c 'kill $(pgrep -f "finder-open loa[d]")' 2>/dev/null || true
    sleep 3
  fi
esac
case "${FO_ONLY:-all}" in all|peer)
  rounds="${FO_PEER_ROUNDS:-20}"
  for c in $ARMS; do
    clients /bin2/finder-open fill -root /mnt/b -dir "peer-$c" -n $((rounds * 125 + 25)) -pattern 'file%05d.txt' -size 9 -sidecars 0
  done
  settled
  for c in $ARMS; do
    clients /bin2/finder-open peer -addr "127.0.0.1:$(port "$c")" -export "$(xport "$c")" -dir "peer-$c" -root /mnt/b -rounds "$rounds" \
      -label "$(arm "$c")" 2>>"$OUT/tables.txt" | tee -a "$OUT/results.jsonl" >/dev/null || ok=1
  done
esac
docker exec -i "$NAME" /bin2/finder-open summary < "$OUT/results.jsonl" | tee "$OUT/summary.md"
log "$([ "$ok" = 0 ] && echo PASS || echo FAIL)"
exit "$ok"
