#!/usr/bin/env bash
# run.sh — one save has one date. See README.md.
#
#   run.sh                      200 saves in each of 6 ways, watched for 90 s
#   SD_N=40 SD_WATCH=10s        a short run
#   SD_JM5=/path/to/jm5         another build of the server (a before/after)
#   SD_JM5_B=/path/to/jm5       another build for the second client only
#   SD_TIME=1 SD_ROUNDS=5       only the time per WRITE and per upload, the two clients in turn
#   SD_KEEP=1                   leave the containers up
#   SD_OUT=DIR                  keep results.jsonl and the server logs there
#
# One Redis, one object store and one container with two clients, in a private
# Docker network; no port is published. Exit 1: a date moved.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
NAME="jm-save-dates-$$"
WORK="$(mktemp -d "${TMPDIR:-$HERE}/.save-dates.XXXXXX")"
OUT="${SD_OUT:-$WORK/out}"
REDIS_IMAGE="redis:7.4-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
SILO_IMAGE="$(sed -n 's/^ *image: \(pgsty\/silo:.*\)$/\1/p' "$ROOT/test/remote-lab/compose.yml" | head -n 1)"
META="redis://$NAME-redis:6379/1"

log() { printf '[save-dates] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }
clients() { docker exec "$NAME" "$@"; }

cleanup() {
  mkdir -p "$OUT"
  for c in a b; do docker exec "$NAME" sh -c "cat /var/jm/$c/jm5.log.* /var/jm/$c/jm5.log 2>/dev/null" > "$OUT/jm5-$c.log" 2>/dev/null || true; done
  [ "${SD_KEEP:-0}" = 1 ] && { log "left running: $NAME (work folder $WORK)"; return; }
  docker exec "$NAME" sh -c 'pkill jm5-; umount -l /mnt/a /mnt/b' >/dev/null 2>&1 || true
  docker rm -f -v "$NAME" "$NAME-redis" "$NAME-silo" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/bin" "$OUT"
chmod 755 "$WORK" "$WORK/bin"
if [ -n "${SD_JM5:-}" ]; then
  cp "$SD_JM5" "$WORK/bin/jm5-a"
else
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -tags nosqlite,nomysql,nopg,notikv,nobadger,noetcd -o "$WORK/bin/jm5-a" ./cmd/jm5)
fi
cp "${SD_JM5_B:-$WORK/bin/jm5-a}" "$WORK/bin/jm5-b"
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$WORK/bin/save-dates" ./test/save-dates)
TIME="${SD_TIME:-0}"
IMAGE="${SD_IMAGE:-jm-save-dates:local}"
[ -n "${SD_IMAGE:-}" ] || docker build -q -t "$IMAGE" -f "$ROOT/test/remote-lab/image/Dockerfile" "$ROOT" >/dev/null

docker network create "$NAME" >/dev/null
docker run -d --name "$NAME-redis" --network "$NAME" --tmpfs /data "$REDIS_IMAGE" \
  redis-server --save '' --appendonly no --notify-keyspace-events KEA >/dev/null
docker run -d --name "$NAME-silo" --network "$NAME" --tmpfs /data -e MINIO_ROOT_USER=savedates -e MINIO_ROOT_PASSWORD=savedates-lab \
  -e MINIO_BROWSER=off "$SILO_IMAGE" server /data >/dev/null
# The clients' data is in memory: a busy disk would be measured otherwise.
docker run -d --name "$NAME" --network "$NAME" --init --cap-add SYS_ADMIN --device /dev/fuse --tmpfs /var/jm:exec \
  --security-opt apparmor:unconfined -v "$WORK/bin:/bin2:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null

for _ in $(seq 60); do
  docker exec -e ACCESS_KEY=savedates -e SECRET_KEY=savedates-lab "$NAME" juicefs format --storage minio \
    --bucket "http://$NAME-silo:9000/vol" --trash-days 0 "$META" vol >"$WORK/format.log" 2>&1 && break
  sleep 0.5
done
clients juicefs status "$META" >/dev/null 2>&1 || { cat "$WORK/format.log" >&2; die "the volume was not formatted"; }
for c in a b; do
  # The attribute cache of the app's own mount (health/fuse.go).
  clients sh -c "mkdir -p /mnt/$c /var/jm/$c && juicefs mount -d '$META' /mnt/$c --attr-cache $([ $c$TIME = b0 ] && echo 0 || echo 10) --cache-dir /var/jm/$c/cache --no-usage-report >/dev/null" \
    || die "mount $c failed"
done

start() { # start CLIENT PORT IDLE: jm5 over the client's mount; prints its export path
  clients sh -c "cd /var/jm/$1 && { [ ! -f jm5.log ] || mv jm5.log jm5.log.1; } && : > jm5.log && HOME=/var/jm/$1 JM_SPOOL_SWEEP_IDLE_SEC=$3 \
    JM_NET_FORCE_CLASS=medium JM_SPOOL_ENABLE=1 JM_DRAIN_PHASE_LOG=$TIME JM_SPOOL_DIR=/var/jm/$1/spool JM_SPOOL_SIZE_GB=2 ${SD_ENV:-} \
    nohup /bin2/jm5-$1 --redis '$META' --fuse-path /mnt/$1 --no-fuse --no-mount --listen 127.0.0.1:$2 \
    --metrics-addr 127.0.0.1:$(($2 + 1)) --db /var/jm/$1/metadata.db >> jm5.log 2>&1 & echo \$! > /var/jm/$1/pid"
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

if [ "$TIME" = 1 ]; then
  A="$(start a 21049 1)"
  B="$(start b 22049 1)"
  for _ in $(seq "${SD_ROUNDS:-1}"); do clients /bin2/save-dates time -a-export "$A" -b-export "$B" -n "${SD_N:-2000}"; done | tee "$OUT/results.jsonl"
  exit 0
fi
A="$(start a 21049 5)"
B="$(start b 22049 5)"
log "both clients are up; running"
clients /bin2/save-dates run -a-export "$A" -b-export "$B" -n "${SD_N:-200}" -watch "${SD_WATCH:-90s}" | tee "$OUT/results.jsonl"
clients /bin2/save-dates busy -a-export "$A" -b-export "$B" | tee -a "$OUT/results.jsonl"
clients /bin2/save-dates late -a-export "$A" -n 50
# A normal quit: after a kill, a save that was still open is set aside instead.
clients sh -c 'p=$(cat /var/jm/a/pid); kill "$p"; for i in $(seq 200); do kill -0 "$p" 2>/dev/null || exit 0; sleep 0.1; done; exit 1' \
  || die "client a did not stop"
A="$(start a 21049 5)"
clients /bin2/save-dates check -a-export "$A" | tee -a "$OUT/results.jsonl"
python3 - "$OUT/results.jsonl" <<'PY'
import json, sys
bad = 0
for r in map(json.loads, open(sys.argv[1])):
    if "way" in r:
        n = r["saves"]
        bad += r["failed"] > 0 or any(r[k] != n for k in ("one_date", "server_has_it", "second_client_same"))
        bad += any(r[k] != (n + 1) // 2 for k in ("same_after_rename", "same_after_rename_on_second"))
        bad += r["peer_save_moves_it"] != n // 2
    elif "busy" in r:
        bad += r["date_moves"] > 10 or not r["same_at_the_end"]
    else:
        bad += r["waiting"] != r["waiting_same"] or r["uploaded"] != r["uploaded_same"]
print("FAIL" if bad else "PASS", file=sys.stderr)
sys.exit(bool(bad))
PY
