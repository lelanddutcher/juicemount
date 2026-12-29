#!/usr/bin/env bash
# linux.sh — the two-Mac test with two simulated Macs in containers.
#
#   linux.sh up                 the lab of ../engine-direct-lab, two clients on it
#                               at the same time, and a plain mount near the server
#   linux.sh restart            both clients from nothing
#   linux.sh run [drive.py's options] CASE...
#   linux.sh link a|b near|far|cut   far is 200 ms, or TWO_FAR_MS
#   linux.sh counter            the commands and round trips that the server's Redis proxy has counted
#   linux.sh logs DIR           copy the logs of both servers
#   linux.sh down
#
# TWO_ENGINES="fuse direct" picks the engine of a and of b (default fuse fuse).
# direct cannot write inside a file yet: --skip inplace,cp,bincp.
#
# TWO_USERS="501 502" are the numbers of the users of a and of b, as the first
# and the second account of a Mac have them. "0 0" runs both as root.
#
# TWO_ENV="NAME=VALUE ..." is more environment for both servers.
#
# ED_PROJECT, ED_STATE, ED_NET, ED_BIN as in ../engine-direct-lab/run.sh. The
# clients run the Linux kernel's NFS client, not the Mac's: what it caches and
# how it saves differ. A fault here is a fault; a pass here is no pass on a Mac.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export ED_PROJECT="${ED_PROJECT:-jm-two-lab}" ED_STATE="${ED_STATE:-.state-two}"
# A lab that is up says its own range; a wrong one would make every cut do nothing.
net="$(docker network inspect -f '{{(index .IPAM.Config 0).Subnet}}' "${ED_PROJECT}_nas" 2>/dev/null | cut -d. -f1,2 || true)"
export ED_NET="${net:-${ED_NET:-10.247}}"
P="$ED_PROJECT"
STATE="$HERE/../remote-lab/$ED_STATE"
NAS="$ED_NET.10.0/24"

user() { # the number of the user of a or b
  local a b _
  read -r a b _ <<< "${TWO_USERS:-501 502}"
  case "$1" in a) echo "$a" ;; b) echo "$b" ;; *) echo 0 ;; esac
}

die() { printf '[two-macs] %s\n' "$*" >&2; exit 2; }
box() { case "$1" in a) echo "$P-fuse" ;; b) echo "$P-direct" ;; server) echo "$P-server" ;; *) die "a, b or server" ;; esac; }

place() { # the scripts and the token, into every container
  local m
  [ -s "$STATE/two.token" ] || (umask 077 && head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$STATE/two.token")
  for m in a b server; do
    docker exec -i "$(box "$m")" sh -c 'umask 077; cat > /var/agent.py' < "$HERE/agent.py"
    docker exec -i "$(box "$m")" sh -c 'umask 077; cat > /var/client.py' < "$HERE/client.py"
    docker exec -i "$(box "$m")" sh -c 'umask 077; cat > /var/two.token' < "$STATE/two.token"
    docker exec "$(box "$m")" chown "$(user "$m")" /var/agent.py /var/two.token
  done
}

up() {
  "$HERE/../engine-direct-lab/run.sh" up
  docker rm -f -v "$P-server" >/dev/null 2>&1 || true
  docker run -d --init --name "$P-server" --hostname near-server --network "${P}_nas" --cap-add SYS_ADMIN --device /dev/fuse \
    --security-opt apparmor:unconfined -e ED_PROXY="$ED_NET.10.20" --entrypoint sleep \
    "$(docker inspect --format '{{.Image}}' "$P-fuse")" infinity >/dev/null
  sed -n 's/^JM_PROXY_ADMIN_PASSWORD=//p' "$STATE/lab.env" | docker exec -i "$P-server" sh -c 'umask 077; mkdir -p /var/ed-secrets; cat > /var/ed-secrets/admin.pass'
  place
  docker exec "$P-server" python3 /var/client.py mount
  restart
  echo "[two-macs] up"
}

restart() { # both clients from nothing, with the engines of TWO_ENGINES
  local m e
  # shellcheck disable=SC2086
  set -- ${TWO_ENGINES:-fuse fuse}
  for m in a b; do
    e="$1"; shift
    link "$m" near # a run that was stopped can leave it cut
    # Nothing is removed while the volume is still mounted below /var/two.
    docker exec "$(box "$m")" sh -c 'umount -f -l /vol 2>/dev/null; pkill -TERM jm5; sleep 2; pkill -9 jm5; pkill -9 -f "^/lab/bin/juicefs"
      for i in 1 2 3; do grep -o " /var/two/[^ ]*" /proc/mounts | while read -r at; do umount -l "$at"; done; done
      ! grep -q " /var/two/" /proc/mounts && rm -rf /var/two /var/jfsCache' || die "$m: an old mount stays"
    # shellcheck disable=SC2086
    docker exec "$(box "$m")" python3 /var/client.py start "$e" "$(user "$m")" ${TWO_ENV:-}
    echo "[two-macs] $m runs with the engine $e, user $(user "$m")"
  done
}

link() {
  local c; c="$(box "$1")"
  docker exec "$c" sh -c '
    while iptables -D INPUT -s "$1" -j DROP 2>/dev/null; do :; done
    while iptables -D OUTPUT -d "$1" -j DROP 2>/dev/null; do :; done
    case "$2" in
      cut) iptables -I INPUT -s "$1" -j DROP; iptables -I OUTPUT -d "$1" -j DROP ;;
      near) tc qdisc del dev eth0 root 2>/dev/null || true ;;
      far) # 200 ms (TWO_FAR_MS) and 30 Mbit/s toward the server only; the driver stays near
        tc qdisc replace dev eth0 root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
        tc qdisc replace dev eth0 parent 1:4 handle 40: netem delay "$3"ms rate 30mbit limit 5000
        tc filter replace dev eth0 parent 1: protocol ip prio 1 u32 match ip dst "$1" flowid 1:4 ;;
      *) exit 2 ;;
    esac' sh "$NAS" "$2" "${TWO_FAR_MS:-200}"
}

run() {
  local at m pid status=0
  # this machine's own address in the clients' network
  at="$(ip -4 route show "$ED_NET.20.0/24" | sed -n 's/.* src \([0-9.]*\).*/\1/p'):${TWO_PORT:-47100}"
  place
  python3 "$HERE/drive.py" --listen "$at" --token "$STATE/two.token" --link "$HERE/linux.sh link" --counter "$HERE/linux.sh counter" "$@" &
  pid=$!
  sleep 1
  for m in a b server; do docker exec -d -u "$(user "$m"):20" "$(box "$m")" python3 /var/agent.py "$m" /vol/two-macs "$at" /var/two.token; done
  wait "$pid" || status=$?
  for m in a b server; do docker exec "$(box "$m")" pkill -f /var/agent.py 2>/dev/null || true; done
  return "$status"
}

logs() {
  mkdir -p "$1"
  local m
  for m in a b; do docker cp -q "$(box "$m"):/var/two/server.log" "$1/$m-server.log"; done
}

cmd="${1:-}"; shift || true
case "$cmd" in
  up) up ;;
  run) run "$@" ;;
  link) link "$@" ;;
  counter) JMLAB_PROJECT="$ED_PROJECT" JMLAB_STATE_DIR="$ED_STATE" "$HERE/../remote-lab/lab.sh" proxy-counter ;;
  restart) place; restart ;;
  logs) logs "$@" ;;
  down)
    for m in a b; do docker exec "$(box "$m")" sh -c 'umount -f -l /vol; pkill -9 jm5; pkill -9 juicefs' >/dev/null 2>&1 || true; done
    docker exec "$P-server" umount -l /vol >/dev/null 2>&1 || true
    docker rm -f -v "$P-server" >/dev/null 2>&1 || true
    "$HERE/../engine-direct-lab/run.sh" down ;;
  *) sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
