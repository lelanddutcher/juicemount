#!/usr/bin/env bash
# run.sh — how often does a save of this Mac replace a teammate's change of the
# last seconds without a conflict copy? See README.md.
#
#   run.sh                            build, all cells once, clean up
#   FL_N=20 FL_T="0.1,1,5"            files in each cell; seconds before our look
#   FL_WHO=plain|mac|webdav           who the teammate is
#   FL_FEED=on|off                    does the news of the change reach this Mac
#   FL_SAVES=rename,twice,direct,offline  how this Mac saves (see README.md)
#   FL_CHANGES=inplace,rename,samedate  how the teammate changes the file
#   FL_LEASES=passthrough|enforce     two Macs behind the server's proxy, which gives one Mac at a time a project
#   FL_RUN=offline                    saves without a link over files that this Mac had read
#                                     (README.md, "Offline saves"); FL_RESTART=stop|kill, FL_NEXT=/path/to/jm5
#   FL_JM5=/path/to/jm5               another build of the server (a before/after)
#   FL_ROOT=/path/to/checkout         build the server from another checkout
#   FL_BUILD=/path/to/jm5             only build the server, to this file
#   FL_OUT=DIR                        keep the results and the servers' logs there
#   FL_KEEP=1                         leave the containers up
#
# One Redis, one object store and one container with the clients, in a private
# Docker network; no port is published.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
SRC="${FL_ROOT:-$ROOT}"
NAME="jm-fresh-look-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.fresh-look.XXXXXX")"
OUT="${FL_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[fresh-look] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
client() { docker exec "$NAME" "$@"; }

cleanup() {
  for c in a b; do docker exec "$NAME" cat "/var/jm/$c/jm5.log" > "$OUT/jm5-$c.log" 2>/dev/null || true; done
  [ "${FL_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  docker exec "$NAME" sh -c 'pkill jm5; umount -l /mnt/a /mnt/b /mnt/t' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}

# The server with the lab's hook: one file more, and two lines that differ.
build() {
  sed 's/^\td.onDrainAdmission = fn$/\td.onDrainAdmission = labAdmission(fn)/' "$SRC/nfs/drainer.go" > "$WORK/drainer.go"
  grep -q labAdmission "$WORK/drainer.go" || die "nfs/drainer.go has no SetOnDrainAdmission"
  sed 's/^func (d \*Drainer) SetProjectLeases(c \*ProjectLeaseClient) { /&labLeases(c); /' "$SRC/nfs/drain_refusal.go" > "$WORK/drain_refusal.go"
  grep -q labLeases "$WORK/drain_refusal.go" || die "nfs/drain_refusal.go has no SetProjectLeases"
  printf '{"Replace":{"%s":"%s","%s":"%s","%s":"%s"}}' "$SRC/nfs/drainer.go" "$WORK/drainer.go" \
    "$SRC/nfs/drain_refusal.go" "$WORK/drain_refusal.go" "$SRC/nfs/zz_lab_look.go" "$HERE/hook/hook.go" > "$WORK/overlay.json"
  (cd "$SRC" && CGO_ENABLED=0 go build -trimpath -overlay "$WORK/overlay.json" \
    -tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd,freshlooklab -o "$1" ./cmd/jm5)
}
if [ -n "${FL_BUILD:-}" ]; then build "$FL_BUILD"; rm -rf "$WORK"; exit; fi
trap cleanup EXIT

if [ "${FL_RUN:-}" = offline ]; then
  : "${FL_LEASES:=passthrough}"
  [ -z "${FL_NEXT:-}" ] || : "${FL_RESTART:=stop}"
else
  [ -z "${FL_LEASES:-}" ] || FL_WHO=mac
fi
mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
if [ -n "${FL_JM5:-}" ]; then cp "$FL_JM5" "$WORK/bin/jm5"; else build "$WORK/bin/jm5"; fi
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/fresh-look" ./test/fresh-look)
IMAGE="${FL_IMAGE:-jm-fresh-look:local}"
[ -n "${FL_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" --tmpfs /data -e MINIO_ROOT_USER=freshlook -e MINIO_ROOT_PASSWORD=freshlook-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
docker run -d --name "$NAME" --network "$NAME" --init --cap-add SYS_ADMIN --device /dev/fuse --tmpfs /var/jm:exec \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=freshlook -e SECRET_KEY=freshlook-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 0 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
client juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }

# With FL_LEASES the two Macs talk to the server's proxy, each under its own name.
# Their files are in a project (a folder in a folder), as the lease needs it.
TO="$NAME-redis:6379" URL_A=redis://127.0.0.1:6380/1 URL_B="$META" MOUNT_A="$META" MOUNT_B="$META" DIR=lab JM5=()
if [ -n "${FL_LEASES:-}" ]; then
  DIR=lab/project JM5=(--replacement-recovery) TO=127.0.0.1:6390
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/jm-respproxy" ./cmd/jm-respproxy)
  # shellcheck disable=SC2016
  client sh -c 'umask 077; mkdir -p /var/jm/p; cd /var/jm/p
    h() { echo "$1" | /bin2/jm-respproxy hash; }
    printf "{\"principals\":[{\"name\":\"admin\",\"kind\":\"admin\",\"argon2id\":\"%s\"},{\"name\":\"mac-a\",\"kind\":\"mac\",\"host\":\"a\",\"argon2id\":\"%s\"},{\"name\":\"mac-b\",\"kind\":\"mac\",\"host\":\"b\",\"argon2id\":\"%s\"}]}" \
      "$(h lab-admin)" "$(h lab-a)" "$(h lab-b)" > principals.json
    printf "{\"listen\":\"127.0.0.1:6390\",\"upstream\":\"%s\",\"principals\":\"/var/jm/p/principals.json\",\"mode\":\"%s\",\"stage_birth\":%s}" "$1" "$2" "$3" > config.json' \
    sh "$NAME-redis:6379" "$FL_LEASES" "$([ "$FL_LEASES" = enforce ] && echo true || echo false)"
  docker exec -d "$NAME" sh -c '/bin2/jm-respproxy -config /var/jm/p/config.json > /var/jm/p/log 2>&1'
  for _ in $(seq 60); do client nc -z 127.0.0.1 6390 2>/dev/null && break; sleep 0.25; done
  client nc -z 127.0.0.1 6390 || { client cat /var/jm/p/log >&2; die "the proxy did not start"; }
  URL_A=redis://mac-a:lab-a@127.0.0.1:6380/1 URL_B=redis://mac-b:lab-b@127.0.0.1:6390/1
  MOUNT_A=redis://mac-a:lab-a@127.0.0.1:6390/1 MOUNT_B="$URL_B"
fi

mount() { # mount NAME REDIS FLAG...
  local m="$1" meta="$2"; shift 2
  # shellcheck disable=SC2016
  client sh -c 'm=$1; shift; mkdir -p /mnt/$m /var/jm/$m; exec juicefs mount -d "$@" >/dev/null' sh "$m" "$meta" "/mnt/$m" \
    --cache-dir "/var/jm/$m/cache" --cache-size 1024 --free-space-ratio 0.01 --no-usage-report "$@" || die "mount $m failed"
}
# The flags of the app's own mount (health/fuse.go, health/volume_settings.go).
APP=(--no-bgjob --max-deletes 0 --heartbeat 60s --max-uploads 4 --max-readahead 1M --buffer-size 512 --prefetch 1
  --demand-first --fast-statfs --attr-cache 10 --entry-cache 60 --dir-entry-cache 60 --negative-entry-cache 5)
mount a "$MOUNT_A" "${APP[@]}"
if [ "${FL_WHO:-plain}" = mac ]; then mount b "$MOUNT_B" "${APP[@]}"; else mount b "$META"; fi
mount t "$META" --attr-cache 0 --entry-cache 0 --dir-entry-cache 0 --negative-entry-cache 0
client mkdir -p "/mnt/t/$DIR"
docker exec -d "$NAME" /bin2/fresh-look feed -listen 127.0.0.1:6380 -to "$TO" -ctl 127.0.0.1:6381

# The app reads through its own cache reader only when it knows the program of the mount.
# Without that it never learns which blocks a file has.
BIN=/bin2/jm5 OWN=""
if [ "${FL_RUN:-}" = offline ]; then
  BIN=/var/jm/jm5 JM5+=(--external-juicefs-is-bundled)
  # shellcheck disable=SC2016
  client sh -c 'cp /bin2/jm5 /var/jm/jm5; cp "$(command -v juicefs)" /var/jm/juicefs'
  OWN="JM_CACHE_DIR=/var/jm/a/cache/$(client juicefs status "$META" 2>/dev/null | sed -n 's/.*"UUID": "\(.*\)".*/\1/p')"
fi

start() { # start CLIENT PORT REDIS ENV: jm5 over the client's mount; prints its export path
  client sh -c "cd /var/jm/$1 && : > jm5.log && HOME=/var/jm/$1 $4 $OWN ${FL_ENV:-} JM_NET_FORCE_CLASS=${FL_CLASS:-fast} \
    JM_DRAIN_WORKERS=32 JM_DRAIN_SMALL_WORKERS=64 JM_SPOOL_ENABLE=1 JM_SPOOL_DIR=/var/jm/$1/spool JM_SPOOL_SIZE_GB=4 \
    nohup $BIN ${JM5[*]} --redis $3 --fuse-path /mnt/$1 --no-fuse --no-mount --log-level ${FL_LOG:-info} \
    --listen 127.0.0.1:$2 --metrics-addr 127.0.0.1:$(($2 + 1)) --db /var/jm/$1/metadata.db >> jm5.log 2>&1 &"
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

if [ "${FL_RUN:-}" = offline ]; then
  A=""
  part() { # shellcheck disable=SC2046
    client /bin2/fresh-look offline-saves -part "$1" -a-export "$A" -dir "$DIR" -redis "$META" -wait "${FL_WAIT:-15s}" \
      $([ -z "${FL_NEXT:-}" ] || echo -phases) $([ -z "${FL_RESTART:-}" ] || echo -restart); }
  part files
  A="$(start a 21049 "$URL_A" JM_LAB_LISTEN=127.0.0.1:21051)"
  log "the saves"
  part save
  if [ -n "${FL_RESTART:-}" ]; then
    log "the app stops ($FL_RESTART), and starts without a link"
    client pkill "$([ "$FL_RESTART" = kill ] && echo -KILL || echo -TERM)" jm5
    for _ in $(seq 120); do client pgrep jm5 >/dev/null || break; sleep 0.25; done
    client cat /var/jm/a/jm5.log > "$OUT/jm5-first.log"
    if [ -n "${FL_NEXT:-}" ]; then
      part phases
      docker cp -q "$FL_NEXT" "$NAME:/var/jm-next" && client sh -c 'cat /var/jm-next > /var/jm/jm5'
    fi
    A="$(start a 21049 "$URL_A" "JM_LAB_OFFLINE=1 JM_LAB_LISTEN=127.0.0.1:21051")"
    [ -n "${FL_NEXT:-}" ] || { log "the saves after the start"; part save2; }
  fi
  log "the link is back"
  part online | tee "$OUT/table.md"
  exit "${PIPESTATUS[0]}"
fi

A="$(start a 21049 "$URL_A" "JM_LAB_LOOK=http://127.0.0.1:21060 JM_LAB_LISTEN=127.0.0.1:21051")"
B=""
[ "${FL_WHO:-plain}" != mac ] || B="$(start b 22049 "$URL_B" "JM_SPOOL_SWEEP_IDLE_SEC=1 JM_LAB_LISTEN=127.0.0.1:22051")"
[ "${FL_WHO:-plain}" != webdav ] || docker exec -d "$NAME" juicefs webdav "$META" 127.0.0.1:9007 --cache-dir /var/jm/dav --no-usage-report
SPOOL_B=http://127.0.0.1:22050/spool
[ -n "$B" ] || SPOOL_B=http://127.0.0.1:21050/spool
log "running"
client /bin2/fresh-look run -a-export "$A" -b-export "$B" -spool-b "$SPOOL_B" -dav http://127.0.0.1:9007 \
  -dir "$DIR" -leases="$([ -n "${FL_LEASES:-}" ] && echo true || echo false)" -who "${FL_WHO:-plain}" -feed "${FL_FEED:-on}" -n "${FL_N:-20}" -t "${FL_T:-0.1,1,5,9,15,30,55}" \
  -saves "${FL_SAVES:-rename,direct,again,again-big}" -changes "${FL_CHANGES:-inplace,rename,samedate}" \
  > "$OUT/results.jsonl" 2> >(tee "$OUT/table.txt" >&2)
