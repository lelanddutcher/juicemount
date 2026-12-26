#!/usr/bin/env bash
# lab.sh — start, shape, mount and stop the JuiceMount remote lab.
#
#   lab.sh up                 build images, start the lab, format the volume,
#                             mount the client (on the lan profile)
#   lab.sh shape PROFILE [alt]  apply a profile from profiles.tsv to the wan
#                             (or to the second router of JMLAB_ROAM=1)
#   lab.sh mount [--cold|--warm]  (re)mount the client; --cold empties its
#                             block cache first, --warm (default) keeps it
#   lab.sh realnas-mount [--cold|--warm] [--ro]
#                             mount a real server's volume through the wan
#                             instead (set up with JMLAB_REALNAS=1; see README)
#   lab.sh umount             unmount the client
#   lab.sh door near|far|cut IP
#                             the way of a real Mac to the server (set up with
#                             JMLAB_DOOR=<this host's address>; lib/door.sh)
#   lab.sh exec CMD...        run a command in the client container
#   lab.sh proxy-counter      the RESP proxy's command/flush counters (JSON)
#   lab.sh cc                 TCP congestion control of silo, respproxy, client
#   lab.sh status             containers and the current wan qdiscs
#   lab.sh down               stop and remove every container, network and
#                             volume of the lab, and its .state directory
#
# Everything lives in Docker project "${JMLAB_PROJECT:-jmlab}". The secrets
# are throwaway, generated into .state/lab.env (git-ignored, mode 600).
# JMLAB_STATE_DIR names another state directory next to this script (for
# example .state-mac), so a second lab in the same checkout keeps its own.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE_NAME="${JMLAB_STATE_DIR:-.state}"
case "$STATE_NAME" in .state*) ;; *) printf '[lab] JMLAB_STATE_DIR must start with .state\n' >&2; exit 2 ;; esac
case "$STATE_NAME" in */*) printf '[lab] JMLAB_STATE_DIR must be a plain name\n' >&2; exit 2 ;; esac
STATE="$HERE/$STATE_NAME"
ENV_FILE="$STATE/lab.env"
export JMLAB_PROJECT="${JMLAB_PROJECT:-jmlab}"
PROXY_IP="${JMLAB_PROXY_IP:-10.231.10.20}"
SILO_IP="${JMLAB_SILO_IP:-10.231.10.30}"
META_URL="redis://admin@$PROXY_IP:6379/1"

log() { printf '[lab] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }

dc() {
  [ -f "$ENV_FILE" ] || die "the lab is not set up: run lab.sh up"
  local files=(-f "$HERE/compose.yml")
  # JMLAB_BBR=1 at setup: the server's BBR overlay (compose.bbr.yml). The
  # choice is kept in .state so every later command uses the same files.
  [ ! -f "$STATE/bbr" ] || files+=(-f "$HERE/compose.bbr.yml")
  # JMLAB_MAC=1 at setup: the WireGuard gateway for a macOS VM (compose.mac.yml,
  # driven by mac-lab.sh).
  [ ! -f "$STATE/mac" ] || files+=(-f "$HERE/compose.mac.yml")
  # JMLAB_ROAM=1 at setup: a second router for path changes (compose.roam.yml,
  # driven by experiments/roam-lab.sh).
  [ ! -f "$STATE/roam" ] || files+=(-f "$HERE/compose.roam.yml")
  # JMLAB_DOOR=ADDRESS at setup: published ports for real Macs
  # (compose.doors.yml). Its address is kept in .state/door.
  local door="${JMLAB_DOOR:-}"
  if [ -f "$STATE/door" ]; then
    files+=(-f "$HERE/compose.doors.yml")
    [ -n "$door" ] || door="$(cat "$STATE/door")"
  fi
  # JMLAB_REALNAS=1 at setup: the alias of a real server (compose.realnas.yml).
  # Its address is kept in .state/realnas (git-ignored), never in the repo.
  local realnas_host="${JMLAB_REALNAS_HOST:-}"
  if [ -f "$STATE/realnas" ]; then
    files+=(-f "$HERE/compose.realnas.yml")
    [ -n "$realnas_host" ] || realnas_host="$(cat "$STATE/realnas")"
  fi
  JMLAB_DOOR="$door" JMLAB_REALNAS_HOST="$realnas_host" JMLAB_COMMIT="$(git -C "$HERE" rev-parse HEAD 2>/dev/null || printf '%040d' 0)" \
    docker compose "${files[@]}" --env-file "$ENV_FILE" "$@"
}
in_client() { dc exec -T client "$@"; }

gen_env() {
  [ -f "$ENV_FILE" ] && return 0
  mkdir -p "$STATE"
  chmod 700 "$STATE"
  local f k
  f="$(mktemp "$STATE/lab.env.XXXXXX")"
  {
    for k in JM_REDIS_PROXY_PASSWORD JM_PROXY_FARM_PASSWORD JM_PROXY_MANAGER_PASSWORD \
             JM_PROXY_BG_PASSWORD JM_PROXY_WEBDAV_PASSWORD JM_PROXY_ADMIN_PASSWORD JMLAB_S3_PASSWORD; do
      printf '%s=%s\n' "$k" "$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    done
    printf 'JMLAB_S3_USER=jmlab\n'
  } > "$f"
  chmod 600 "$f"
  mv "$f" "$ENV_FILE"
}

env_get() { sed -n "s/^$1=//p" "$ENV_FILE"; }

# The NAS-side containers send to the client through the wan. Turn off their
# segmentation offloads (in their own network namespaces) so the wan shapes
# and drops real 1500-byte packets, not 64 KB super-packets: loss applied to
# a super-packet would drop 40 packets at once.
nas_offloads_off() {
  local svc cid
  for svc in respproxy silo iperf; do
    cid="$(dc ps -q "$svc")"
    [ -n "$cid" ] || die "service $svc is not running"
    docker run --rm --network "container:$cid" --cap-add NET_ADMIN --entrypoint /bin/sh "jmlab:${JMLAB_TAG:-local}" \
      -c 'ethtool -K eth0 tso off gso off gro off >/dev/null 2>&1 || true'
  done
}

wait_proxy() {
  local cid
  cid="$(dc ps -q respproxy)"
  for _ in $(seq 60); do
    docker exec "$cid" wget -q -O /dev/null http://127.0.0.1:9180/stats 2>/dev/null && return 0
    sleep 1
  done
  dc logs --tail 40 respproxy >&2
  die "the RESP proxy did not come up"
}

format_volume() {
  if in_client juicefs status "$META_URL" >/dev/null 2>&1; then
    log "volume already formatted"
    return 0
  fi
  local _ fmtargs=()
  # JMLAB_ENCRYPT=1: an encrypted volume (aes256gcm-rsa) with a throwaway
  # RSA key in the state directory, which the client sees under /lab.
  if [ "${JMLAB_ENCRYPT:-0}" = 1 ]; then
    command -v openssl >/dev/null || die "JMLAB_ENCRYPT=1 needs openssl on this host"
    [ -f "$STATE/encrypt.pem" ] || (umask 077 && openssl genrsa -out "$STATE/encrypt.pem" 2048 2>/dev/null) \
      || die "openssl genrsa failed"
    chmod 644 "$STATE/encrypt.pem" # read by the client container's root; .state itself is 700
    fmtargs=(--encrypt-rsa-key "/lab/$STATE_NAME/encrypt.pem")
    log "formatting an encrypted volume"
  fi
  # JMLAB_BLOCK_SIZE: the JuiceFS block size in KiB (default 4096). An
  # encrypted volume fetches a whole block per cold read, so this sets the
  # first-byte cost on a slow link.
  if [ -n "${JMLAB_BLOCK_SIZE:-}" ]; then
    case "$JMLAB_BLOCK_SIZE" in *[!0-9]*) die "JMLAB_BLOCK_SIZE is a size in KiB" ;; esac
    fmtargs+=(--block-size "$JMLAB_BLOCK_SIZE")
    log "block size ${JMLAB_BLOCK_SIZE} KiB"
  fi
  for _ in $(seq 30); do
    if dc exec -T -e ACCESS_KEY="$(env_get JMLAB_S3_USER)" -e SECRET_KEY="$(env_get JMLAB_S3_PASSWORD)" client \
         juicefs format --storage minio --bucket "http://$SILO_IP:9000/jmlab" --trash-days 0 \
         "${fmtargs[@]}" --no-update "$META_URL" jmlab >/dev/null 2>"$STATE/format.err"; then
      log "volume formatted"
      return 0
    fi
    sleep 2
  done
  cat "$STATE/format.err" >&2
  die "juicefs format failed"
}

# The client mount: the flags the Mac app gives its own juicefs child
# (health/fuse.go: desktopJuiceFSMountArgs, session, readahead and metadata
# cache TTLs), with the slow-link class policy for buffer, prefetch and
# object timeouts (internal/netprofile, desktopJuiceFSObjectIOArgs), and
# --demand-first (desktopJuiceFSDemandFirstArgs).
# JMLAB_MOUNT_OPTS appends to them.
MOUNT_FLAGS=(
  --no-usage-report --no-bgjob --max-deletes 0
  --heartbeat 60s --max-uploads 4 --max-readahead 1M
  --buffer-size 512 --prefetch 1
  --get-timeout 2m --put-timeout 3m --io-retries 3
  --attr-cache 10 --entry-cache 60 --dir-entry-cache 60 --negative-entry-cache 5
  --cache-dir /var/jfscache --cache-size 20480 --free-space-ratio 0.01
)
# JMLAB_DEMAND_FIRST=0 mounts without --demand-first, for a before/after
# comparison (the app's own rollback switch is JM_JFS_DEMAND_FIRST=0).
[ "${JMLAB_DEMAND_FIRST:-1}" = 0 ] || MOUNT_FLAGS+=(--demand-first)

do_umount() {
  # shellcheck disable=SC2016
  in_client sh -c '
    if grep -q " /jfs fuse" /proc/mounts; then umount /jfs 2>/dev/null || umount -l /jfs; fi
    for i in $(seq 100); do pgrep -x juicefs >/dev/null || exit 0; sleep 0.1; done
    pkill -9 -x juicefs; sleep 1' || true
}

# do_mount [--cold] [META_URL [EXTRA_FLAG...]]: the lab volume by default.
do_mount() {
  local cold=0 meta="$META_URL"
  [ "${1:-}" != --cold ] || cold=1
  [ $# -eq 0 ] || shift
  [ $# -eq 0 ] || { meta="$1"; shift; }
  do_umount
  if [ "$cold" = 1 ]; then in_client sh -c 'rm -rf /var/jfscache && mkdir -p /var/jfscache'; fi
  # Timed inside the container; prints mount_ms=N. `juicefs mount -d`
  # returns once the mount answers.
  # shellcheck disable=SC2016,SC2086
  in_client sh -c 's=$(date +%s%N); juicefs mount -d "$@" >/dev/null || exit 1; e=$(date +%s%N)
    grep -q " /jfs fuse" /proc/mounts || { echo "/jfs is not mounted" >&2; exit 1; }
    echo "mount_ms=$(( (e - s) / 1000000 ))"' mount \
    "$meta" /jfs "${MOUNT_FLAGS[@]}" "$@" ${JMLAB_MOUNT_OPTS:-} --log /var/log/juicefs.log \
    2>"$STATE/mount.err" || {
      cat "$STATE/mount.err" >&2; in_client tail -n 30 /var/log/juicefs.log >&2 || true
      die "mount failed"; }
}

cmd="${1:-}"; shift || true
case "$cmd" in
  up)
    command -v docker >/dev/null || die "docker is required"
    gen_env
    if [ "${JMLAB_BBR:-0}" = 1 ]; then : > "$STATE/bbr"; log "server sends with BBR (compose.bbr.yml)"; fi
    if [ "${JMLAB_MAC:-0}" = 1 ]; then : > "$STATE/mac"; log "with the macOS VM gateway (compose.mac.yml)"; fi
    if [ "${JMLAB_ROAM:-0}" = 1 ]; then : > "$STATE/roam"; log "with a second router for path changes (compose.roam.yml)"; fi
    if [ "${JMLAB_REALNAS:-0}" = 1 ]; then
      [ -n "${JMLAB_REALNAS_HOST:-}" ] || die "JMLAB_REALNAS=1 needs JMLAB_REALNAS_HOST (the real server's address)"
      (umask 077 && printf '%s\n' "$JMLAB_REALNAS_HOST" > "$STATE/realnas")
      log "with the real-server alias at ${JMLAB_REALNAS_IP:-10.231.10.50} (compose.realnas.yml)"
    fi
    [ -z "${JMLAB_DOOR:-}" ] || (umask 077 && printf '%s\n' "$JMLAB_DOOR" > "$STATE/door")
    log "building images and starting project $JMLAB_PROJECT"
    dc up -d --build --wait --quiet-pull >&2
    nas_offloads_off
    wait_proxy
    format_volume
    do_mount
    log "up: client mounted /jfs on the lan profile"
    ;;
  shape)
    # lab.sh shape PROFILE [ROUTER]: ROUTER is wan (default) or alt.
    { [ $# -eq 1 ] || [ $# -eq 2 ]; } || die "usage: lab.sh shape PROFILE [wan|alt]"
    dc exec -T "${2:-wan}" /lab/lib/shape.sh "$1"
    ;;
  mount)
    case "${1:-}" in ''|--cold|--warm) ;; *) die "usage: lab.sh mount [--cold|--warm]" ;; esac
    do_mount "${1:-}" ;;
  realnas-mount)
    # The real server's volume, reached at the alias through the wan. Its
    # proxy password comes from the caller's environment and goes to juicefs
    # as META_PASSWORD (never argv); the object key comes from the volume's
    # own settings. JMLAB_REALNAS_BUCKET names the bucket.
    [ -f "$STATE/realnas" ] || die "the lab was not set up with JMLAB_REALNAS=1"
    [ -n "${JMLAB_REALNAS_META_PASSWORD:-}" ] || die "set JMLAB_REALNAS_META_PASSWORD"
    [ -n "${JMLAB_REALNAS_BUCKET:-}" ] || die "set JMLAB_REALNAS_BUCKET (the volume's bucket name)"
    rn_ip="${JMLAB_REALNAS_IP:-10.231.10.50}"
    rn_cold="" rn_flags=(--bucket "http://$rn_ip:${JMLAB_REALNAS_S3_PORT:-30151}/$JMLAB_REALNAS_BUCKET")
    for a in "$@"; do
      case "$a" in
        --cold) rn_cold=--cold ;; --warm) ;; --ro) rn_flags+=(--read-only) ;;
        *) die "usage: lab.sh realnas-mount [--cold|--warm] [--ro]" ;;
      esac
    done
    rn_meta="${JMLAB_REALNAS_META_URL:-redis://admin@$rn_ip:30279/1}"
    # The lab client's META_PASSWORD is the lab's own; this mount gets the
    # real one by name from this environment (`exec -e NAME`, no value on argv).
    export META_PASSWORD="$JMLAB_REALNAS_META_PASSWORD"
    in_client() { dc exec -T -e META_PASSWORD client "$@"; }
    do_mount "${rn_cold:---warm}" "$rn_meta" "${rn_flags[@]}"
    ;;
  umount) do_umount ;;
  door)
    [ -f "$STATE/door" ] || die "the lab was not set up with JMLAB_DOOR"
    dc exec -T door /lab/lib/door.sh "$@"
    ;;
  exec) in_client "$@" ;;
  proxy-counter)
    docker exec "$(dc ps -q respproxy)" wget -q -O - http://127.0.0.1:9180/counter
    ;;
  cc)
    # The TCP congestion control each service uses for new connections.
    for svc in silo respproxy client; do
      printf '%s %s\n' "$svc" "$(docker exec "$(dc ps -q "$svc")" cat /proc/sys/net/ipv4/tcp_congestion_control)"
    done
    ;;
  status)
    dc ps
    dc exec -T wan tc qdisc show
    ;;
  _cid) # internal: the container id of one service (mac-lab.sh)
    [ $# -eq 1 ] || die "usage: lab.sh _cid SERVICE"
    dc ps -q "$1" ;;
  down)
    if [ -f "$ENV_FILE" ]; then
      do_umount 2>/dev/null || true
      dc down --volumes --remove-orphans --timeout 5 >&2
    fi
    rm -rf "$STATE"
    log "down: project $JMLAB_PROJECT removed"
    ;;
  *) sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
