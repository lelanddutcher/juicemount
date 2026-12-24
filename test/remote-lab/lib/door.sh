#!/bin/sh
# door.sh — runs INSIDE the door container (compose.doors.yml).
#
#   door.sh run               set up, then wait (the container's command)
#   door.sh near|far|cut IP   the way of the Mac at IP from now on:
#                             near  straight to the server
#                             far   through the wan, with its profile
#                             cut   every packet is lost, in both directions
#   door.sh list              the Macs and their ways
#
# near and far end the Mac's open connections, as a change of the network does.
# A cut and the way back do not: the connections stand still and go on. Only
# this container's own network namespace changes.
set -eu
FAR=2 # the mark of a packet that goes through the wan

way() { iptables -t mangle -S MACS 2>/dev/null | sed -n "s/^-A MACS -s $1\/32 .*--comment \(.*\) -j.*/\1/p" | head -n 1; }

forget() { # remove every rule of one Mac
  for rule in "mangle MACS -s" "filter MACS -s" "filter MACS -d"; do
    # shellcheck disable=SC2086
    set -- "$1" $rule
    iptables -t "$2" -S "$3" | grep -E -- "$4 $1/32( |\$)" | sed 's/^-A/-D/' | while read -r line; do
      # shellcheck disable=SC2086
      iptables -t "$2" $line
    done
  done
}

case "${1:-}" in
  run)
    : "${NAS_SUBNET:?}" "${WAN_REMOTE_IP:?}" "${PROXY_IP:?}" "${SILO_IP:?}"
    # Real 1500-byte packets through the wan, as in the client (see lab.sh).
    for i in /sys/class/net/eth*; do ethtool -K "${i##*/}" tso off gso off gro off 2>/dev/null || true; done
    ip route replace "$NAS_SUBNET" via "$WAN_REMOTE_IP" table 100
    ip rule add fwmark "$FAR" table 100
    iptables -t nat -A PREROUTING -p tcp --dport 6379 -j DNAT --to-destination "$PROXY_IP:6379"
    iptables -t nat -A PREROUTING -p tcp --dport 9000 -j DNAT --to-destination "$SILO_IP:9000"
    iptables -t nat -A POSTROUTING -d "$NAS_SUBNET" -j MASQUERADE
    iptables -t mangle -N MACS
    iptables -t mangle -A PREROUTING -j MACS
    # A Mac that nobody named gets no answer.
    iptables -N MACS
    iptables -P FORWARD DROP
    iptables -A FORWARD -j MACS
    touch /run/door.ready
    echo "door: open; name the Macs with: lab.sh door near|far IP"
    exec sleep infinity
    ;;
  near | far | cut)
    mac="${2:?usage: door.sh near|far|cut IP}"
    echo "$mac" | grep -qE '^[0-9]+(\.[0-9]+){3}$' || { echo "door: not an address: $mac" >&2; exit 2; }
    was="$(way "$mac")"
    forget "$mac"
    route="$1"
    # A cut keeps the way that the Mac had, so that its connections can go on.
    if [ "$1" = cut ]; then route="${was#cut-}"; [ -n "$route" ] || route=near; fi
    mark=1
    [ "$route" != far ] || mark="$FAR"
    name="$1"
    [ "$1" != cut ] || name="cut-$route"
    iptables -t mangle -A MACS -s "$mac" -m comment --comment "$name" -j MARK --set-mark "$mark"
    if [ "$1" != cut ]; then
      # Connections of the other way end: their packets get no way back.
      if [ -n "$was" ] && [ "${was#cut-}" != "$route" ]; then
        iptables -A MACS -s "$mac" -p tcp -m conntrack --ctstate ESTABLISHED -m connmark ! --mark "$mark" -j REJECT --reject-with tcp-reset
      fi
      iptables -A MACS -s "$mac" -j CONNMARK --set-mark "$mark"
      iptables -A MACS -s "$mac" -j ACCEPT
      iptables -A MACS -d "$mac" -j ACCEPT
    fi
    ;;
  list)
    iptables -t mangle -S MACS | sed -n 's/^-A MACS -s \([0-9.]*\)\/32 .*--comment \(.*\) -j.*/\1 \2/p'
    ;;
  *)
    sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
