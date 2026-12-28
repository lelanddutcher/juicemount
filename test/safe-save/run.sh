#!/usr/bin/env bash
# run.sh — saves files in the ways of TextEdit, Preview and Blender through
# JuiceMount's own server, over a real NFS mount, and counts each wrong answer.
# See README.md.
#
#   run.sh                      build, save, check, clean up
#   SS_CPUS=4                  processors that the clients may use
#   SS_SAVES=10                 saves of each file
#   SS_WAYS=textedit:36,...     files for each way to save (see probe.py)
#   SS_MOUNTS=noac,product      the attribute times of the program's NFS mount
#   SS_LOAD=1                   a busy computer: three processors, shared with six other busy programs
#   SS_JM5=/path/to/jm5         another build of the server (a before/after)
#   SS_IMAGE=NAME               a ready image with juicefs
#   SS_STRICT=1                 fail also on what README.md calls known
#   SS_SECOND=10                seconds that the second client has to show each save (0: only the last one is checked)
#   SS_CHASE=3                  seconds that a reader on the second client reads a file while the new one takes its name
#   SS_END=45                   seconds that each side has to show the last save of each file
#   SS_WATCHERS=2               readers that ask the second client's server itself, in NFS calls
#   SS_ENGINE=direct            both servers use the engine without a mount (fuse: over their mount)
#   SS_ENV="JM_X=1"             extra settings for the server
#   SS_NAMES=60                 seconds that the kernel keeps a file name; 0, as a Mac's mount does
#   SS_OUT=DIR                  keep the report and the servers' logs there
#   SS_LIMIT=600                seconds after which a lab that hangs says where, and ends
#   SS_KEEP=1                   leave the containers up
#
# One Redis, one object store and one container with the clients, in a private
# Docker network; no port is published. Exit 1: a check failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
NAME="jm-safe-save-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.safe-save.XXXXXX")"
OUT="${SS_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[safe-save] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
client() { docker exec "$NAME" "$@"; }

cleanup() {
  mkdir -p "$OUT"
  for c in a b; do docker exec "$NAME" sh -c "cat /var/jm/$c/jm5.log" > "$OUT/jm5-$c.log" 2>/dev/null || true; done
  docker exec "$NAME" sh -c 'cat /var/jm/a/Library/Logs/JuiceMount/stall-dumps/*' > "$OUT/jm5-a-stalls.txt" 2>/dev/null || rm -f "$OUT/jm5-a-stalls.txt"
  docker exec "$NAME" cat /var/jm/report.json > "$OUT/report.json" 2>/dev/null || true
  [ "${SS_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  # The NFS mounts go first, while their server still answers.
  docker exec "$NAME" sh -c 'pkill -f probe.py; umount -f -l /vol/noac /vol/product /volb; pkill jm5; umount -l /mnt/a /mnt/b /mnt/t' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
python3 "$HERE/probe.py" --self-test || die "probe.py --self-test: the lab's own rule for the last look is wrong"
cp "$HERE/probe.py" "$WORK/bin/"
if [ -n "${SS_JM5:-}" ]; then
  cp "$SS_JM5" "$WORK/bin/jm5"
else
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd -o "$WORK/bin/jm5" ./cmd/jm5)
fi
IMAGE="${SS_IMAGE:-jm-safe-save:local}"
[ -n "${SS_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create ${SS_SUBNET:+--subnet "$SS_SUBNET"} "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" --tmpfs /data -e MINIO_ROOT_USER=safesave -e MINIO_ROOT_PASSWORD=safesave-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
# The servers' state is in memory: on a shared disk the lab measures the disk.
# A save is taken only while 10 GiB stay free, so the memory disk must look larger
# than that. It uses only what is written to it.
docker run -d --name "$NAME" --network "$NAME" --cpus "${SS_CPUS:-4}" --init --cap-add SYS_ADMIN --device /dev/fuse --tmpfs /var/jm:exec,size=32g \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=safesave -e SECRET_KEY=safesave-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 1 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
client juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }

mount() { # mount NAME FLAG...
  local m="$1"; shift
  # shellcheck disable=SC2016
  client sh -c 'm=$1; shift; mkdir -p /mnt/$m /var/jm/$m; exec juicefs mount -d "$@" >/dev/null' sh "$m" "$META" "/mnt/$m" \
    --cache-dir "/var/jm/$m/cache" --cache-size 1024 --free-space-ratio 0.01 --no-usage-report "$@" || die "mount $m failed"
}
# The flags of the app's own mount (health/fuse.go, health/volume_settings.go),
# but for the names. On a Mac the mount keeps no names (juicefs mounts with
# novncache), whatever --entry-cache says. The Linux kernel keeps them for that
# time: with the app's 60 s, a file that a teammate replaced stays the old file
# for a minute, and each read of it by the second client is told "try later"
# until then. SS_NAMES=60 shows that.
NAMES="${SS_NAMES:-0}"
APP=(--no-bgjob --max-deletes 0 --heartbeat 60s --max-uploads 4 --max-readahead 1M --buffer-size 512 --prefetch 1
  --demand-first --fast-statfs --attr-cache 10 --entry-cache "$NAMES" --dir-entry-cache "$NAMES"
  --negative-entry-cache "$([ "$NAMES" = 0 ] && echo 0 || echo 5)")
mount a "${APP[@]}"
mount b "${APP[@]}"
mount t --attr-cache 0 --entry-cache 0 --dir-entry-cache 0 --negative-entry-cache 0
client mkdir -p /mnt/t/lab

start() { # start CLIENT PORT: jm5 over the client's mount; prints its export path
  local jm5=/bin2/jm5 over="--fuse-path /mnt/$1 --no-fuse"
  if [ "${SS_ENGINE:-fuse}" = direct ]; then
    # The engine without a mount starts juicefs itself, and takes only the one beside the server.
    client sh -c "cp /bin2/jm5 /var/jm/$1/jm5 && cp \"\$(command -v juicefs)\" /var/jm/$1/juicefs"
    jm5="/var/jm/$1/jm5" over=""
  fi
  client sh -c "cd /var/jm/$1 && : > jm5.log && HOME=/var/jm/$1 ${SS_ENV:-} JM_ENGINE=${SS_ENGINE:-fuse} JM_NET_FORCE_CLASS=fast JM_SPOOL_ENABLE=1 \
    JM_SPOOL_DIR=/var/jm/$1/spool JM_SPOOL_SIZE_GB=4 nohup $jm5 --redis $META $over --no-mount \
    --log-level ${SS_LOG:-info} --listen 127.0.0.1:$2 --metrics-addr 127.0.0.1:$(($2 + 1)) --db /var/jm/$1/metadata.db >> jm5.log 2>&1 &"
  local x
  for _ in $(seq 240); do
    x="$(client sed -n 's/.*"export":"\(\/jm-[0-9a-f]*\)".*/\1/p' "/var/jm/$1/jm5.log" | head -n 1)"
    if [ -n "$x" ] && client nc -z 127.0.0.1 "$2" 2>/dev/null \
      && client grep -q 'keyspace push: subscribed' "/var/jm/$1/jm5.log"; then echo "$x"; return; fi
    sleep 0.25
  done
  client tail -n 30 "/var/jm/$1/jm5.log" >&2
  die "server $1 did not start"
}
nfs() { # nfs FOLDER PORT EXPORT OPTIONS
  client sh -c "mkdir -p $1; mount -i -t nfs -o vers=3,addr=127.0.0.1,proto=tcp,port=$2,mountport=$2,mountproto=tcp,nolock,hard,nosharecache,timeo=400,$4 127.0.0.1:$3 $1" \
    || die "the NFS mount on $1 failed"
}
A="$(start a 21049)"
B="$(start b 22049)"
# What the app mounts with (bridge): files 1 to 3 seconds, folders 1 to 2.
PRODUCT=acregmin=1,acregmax=3,acdirmin=1,acdirmax=2
nfs /vol/product 21049 "$A" "$PRODUCT"
nfs /vol/noac 21049 "$A" noac
nfs /volb 22049 "$B" "$PRODUCT"

if [ "${SS_LOAD:-0}" != 0 ]; then
  # Three processors for all of it, shared with six programs that only count.
  docker update --cpus 3 "$NAME" >/dev/null
  docker exec -d "$NAME" sh -c 'for _ in 1 2 3 4 5 6; do python3 -c "while True: pass" & done; wait'
fi
log "running"
ok=0
client python3 /bin2/probe.py --saves "${SS_SAVES:-10}" --ways "${SS_WAYS:-textedit:36,quick:4,preview:4,blender:4,late:8}" \
  --mounts "${SS_MOUNTS:-noac,product}" --export "$A" --export-b "$B" --limit "${SS_LIMIT:-600}" ${SS_STRICT:+--strict} \
  --second "${SS_SECOND:-0}" --chase "${SS_CHASE:-0}" --end "${SS_END:-45}" --watchers "${SS_WATCHERS:-2}" | tee "$OUT/result.txt" || ok=1
exit "$ok"
