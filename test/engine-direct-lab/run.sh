#!/usr/bin/env bash
# run.sh — can macFUSE go? The app's server without a FUSE mount
# (JM_ENGINE=direct) against the same server with one (JM_ENGINE=fuse).
#
#   run.sh up                     build, start the containers, write the fixture
#   run.sh case NAME [lan|abroad] [fuse|direct] [edlab flags]
#                                 one case; without an arm, both
#   run.sh all [lan|abroad]       every case of that link, both arms
#   run.sh long [lan|abroad]      the long versions: kill (10 minutes, 20 GB)
#                                 on lan, rename (100 per run) on abroad
#   run.sh selfcheck              plant a fault in every case; each must fail
#   run.sh summary [FILE...]      the table of $ED_OUT/results.jsonl
#   run.sh down                   remove every container, network and volume
#
# Cases: rewrite kill busy flags pins replace rename spool freeze linkdown
# restart, and by themselves pinchange, folders, reopen, offlinesave, offlinemove,
# cutduringsave, writeaftercut, cutduringchanges, begunupload, manysaves, saveinplace and killsave (README.md says what each checks).
# saveinplace also takes the link thin-far (10 Mbit/s, 200 ms).
# Results: ED_OUT (default results/<time>, git-ignored): results.jsonl and each
# run's logs.
#
# ED_ARMS=direct (or fuse) runs one arm; ED_CASES="kill busy" some cases.
# ED_BIN=DIR tests binaries built elsewhere (jm5, juicefs, jmapp). The servers,
# the volume and the link come from ../remote-lab, as project ED_PROJECT.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
RLAB="$ROOT/test/remote-lab"
export JMLAB_PROJECT="${ED_PROJECT:-jm-engine-lab}" JMLAB_STATE_DIR="${ED_STATE:-.state-engine}" JMLAB_BBR=1
NET="${ED_NET:-10.237}"
export JMLAB_NAS_SUBNET="$NET.10.0/24" JMLAB_NAS_DYNAMIC="$NET.10.128/25" JMLAB_REMOTE_SUBNET="$NET.20.0/24" \
  JMLAB_REMOTE_DYNAMIC="$NET.20.128/25" JMLAB_PROXY_IP="$NET.10.20" JMLAB_SILO_IP="$NET.10.30" \
  JMLAB_IPERF_IP="$NET.10.40" JMLAB_WAN_NAS_IP="$NET.10.2" JMLAB_WAN_REMOTE_IP="$NET.20.2" JMLAB_CLIENT_IP="$NET.20.10"
P="$JMLAB_PROJECT"
STATE="$RLAB/$JMLAB_STATE_DIR"
BIN="$STATE/engine-bin"
LAB="$RLAB/lab.sh"
if [ -z "${ED_OUT:-}" ]; then
  last="$HERE/results/last"
  case "${1:-}" in summary) ED_OUT="$(cat "$last" 2>/dev/null || true)" ;; esac
  [ -n "${ED_OUT:-}" ] || ED_OUT="$HERE/results/$(date +%Y%m%d-%H%M%S)"
fi
OUT="$ED_OUT"
LAN_CASES="${ED_CASES:-rewrite kill busy flags pins replace rename spool freeze linkdown restart}"
# Not on abroad: flags (the link class is set, not measured), spool (1.5 GiB up
# a thin link takes an hour), pins (the same cache code as on lan).
ABROAD_CASES="${ED_CASES:-rename rewrite kill busy replace freeze linkdown restart}"

log() { printf '[engine-lab] %s\n' "$*" >&2; }
die() { log "$*"; exit 2; }

build() {
  mkdir -p "$BIN"
  chmod 755 "$STATE" "$BIN"
  local tags=nosqlite,nomysql,nopg,notikv,nobadger,noetcd overlay="$BIN/overlay.json"
  if [ -n "${ED_BIN:-}" ]; then
    cp "$ED_BIN/jm5" "$ED_BIN/juicefs" "$ED_BIN/jmapp" "$BIN/"
  else
    printf '{"Replace":{"%s/bridge/zz_lab_main.go":"%s/app/labmain.go.txt"}}\n' "$ROOT" "$HERE" > "$overlay"
    (cd "$ROOT" && CGO_ENABLED=0 go build -p 4 -trimpath -tags "$tags" -o "$BIN/jm5" ./cmd/jm5)
    # The app's own library as a program (the pins case). It needs cgo; a static
    # link lets it run in the lab's image. The linker's getaddrinfo notes are
    # expected, so its output is shown only when it fails.
    (cd "$ROOT" && CGO_ENABLED=1 go build -p 4 -trimpath -tags h4startupacceptance -overlay "$overlay" \
      -ldflags '-linkmode external -extldflags -static' -o "$BIN/jmapp" ./bridge) >"$BIN/jmapp.log" 2>&1 \
      || { cat "$BIN/jmapp.log" >&2; die "the app library did not build"; }
    docker cp "$("$LAB" _cid client):/usr/local/bin/juicefs" "$BIN/juicefs" >/dev/null
  fi
  build_probe
  chmod 755 "$BIN"/*
}

build_probe() {
  (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$BIN/edlab" ./test/engine-direct-lab/edlab \
    && CGO_ENABLED=0 go build -trimpath -o "$BIN/juicemount-mount-probe" ./test/engine-direct-lab/mountprobe)
}

# principals: both clients as enrolled Macs in the proxy (kind mac, its host
# name), as the Manager enrolls them; never as admin. Passwords go by stdin.
principals() {
  local arm pcid pass hash list='[]'
  pcid="$("$LAB" _cid respproxy)"
  for arm in fuse direct; do
    pass="$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    hash="$(printf '%s' "$pass" | docker exec -i "$pcid" jm-respproxy hash)"
    printf '%s' "$pass" | docker exec -i "$P-$arm" sh -c 'umask 077; mkdir -p /var/ed-secrets; cat > /var/ed-secrets/mac.pass'
    sed -n 's/^JM_PROXY_ADMIN_PASSWORD=//p' "$STATE/lab.env" | docker exec -i "$P-$arm" sh -c 'umask 077; cat > /var/ed-secrets/admin.pass'
    list="$(jq -cn --argjson l "$list" --arg n "lab-$arm" --arg h "mac-$arm" --arg a "$hash" '$l + [{name: $n, kind: "mac", host: $h, argon2id: $a}]')"
  done
  # shellcheck disable=SC2016
  printf '%s' "$list" | docker exec -i "$pcid" sh -c '
    set -e; umask 077; d=/etc/jm-respproxy; f=$d/principals.json; new=$(cat)
    (
      flock 9
      tmp=$(mktemp "$d/.principals.json.tmp-XXXXXX")
      jq --argjson new "$new" ".principals = ([.principals[] | select(.name | IN(\$new[].name) | not)] + \$new)" "$f" > "$tmp"
      chmod 0600 "$tmp"; mv -f "$tmp" "$f"
    ) 9>>"$d/.principals.lock"
    sum=$(sha256sum "$f" | cut -d" " -f1)
    echo "$sum $(date +%s)" > "$d/reload.request"
    for i in $(seq 30); do grep -q "$sum" "$d/reload.applied" 2>/dev/null && exit 0; sleep 0.5; done
    echo "the proxy did not apply the principals" >&2; exit 1'
}

client() { # client ARM ADDRESS
  local arm="$1" ip="$2" name="$P-$1"
  docker rm -f -v "$name" >/dev/null 2>&1 || true
  docker run -d --init --name "$name" --hostname "mac-$arm" --network "${P}_remote" --ip "$ip" \
    --cap-add NET_ADMIN --cap-add SYS_ADMIN --cap-add SYS_PTRACE --device /dev/fuse --security-opt apparmor:unconfined \
    -e ED_PROXY="$JMLAB_PROXY_IP" -e ED_SILO="$JMLAB_SILO_IP" -e ED_NAS_SUBNET="$JMLAB_NAS_SUBNET" -e ED_PRINCIPAL="lab-$arm" \
    -v "$BIN:/lab/bin:ro" --entrypoint sleep "$(docker inspect --format '{{.Image}}' "$("$LAB" _cid client)")" infinity >/dev/null
  # The app probes a mount with /bin/test, which this image keeps in /usr/bin.
  docker exec "$name" sh -c "ethtool -K eth0 tso off gso off gro off >/dev/null 2>&1 || true
    ip route replace $JMLAB_NAS_SUBNET via $JMLAB_WAN_REMOTE_IP
    [ -e /bin/test ] || ln -s /usr/bin/test /bin/test"
}

up() {
  command -v jq >/dev/null || die "jq is required"
  "$LAB" up
  "$LAB" umount
  # Trash on, as on a real server: a replaced file keeps its old bytes there.
  "$LAB" exec juicefs config "redis://admin@$JMLAB_PROXY_IP:6379/1" --trash-days 1 >/dev/null 2>&1 || die "trash was not set"
  build
  client fuse "$NET.20.21"
  client direct "$NET.20.22"
  principals
  docker exec "$P-direct" /lab/bin/edlab fixture
  log "up"
}

# one CASE PROFILE ARM [FLAGS]: a case in one client; its line goes to
# results.jsonl. The link must have the profile already.
one() {
  local name="$1" profile="$2" arm="$3" line status=0 label
  shift 3
  mkdir -p "$OUT"
  label="$name-$profile-$arm-$(date +%H%M%S)"
  line="$(docker exec "$P-$arm" /lab/bin/edlab case -name "$name" -profile "$profile" -arm "$arm" "$@" 2>"$OUT/$label.log")" || status=$?
  if [ -z "$line" ]; then tail -n 5 "$OUT/$label.log" >&2; die "$label: no result"; fi
  printf '%s\n' "$line" >> "$OUT/results.jsonl"
  docker cp -q "$P-$arm:/var/ed-logs" "$OUT/$label.logs" >/dev/null 2>&1 || true
  log "$name $profile $arm: $([ "$status" = 0 ] && echo pass || echo FAIL)"
  return 0
}

shape() {
  case "$1" in lan|abroad|thin-far) ;; *) die "the link is lan, abroad or thin-far" ;; esac
  "$LAB" shape "$1" >/dev/null
}

# The arms take turns. Side by side they would be two Macs that work on one
# volume, and each would see the other's changes. Two labs with different
# ED_PROJECT, ED_STATE and ED_NET can run at the same time.
both() {
  local name="$1" profile="$2" arm
  shift 2
  for arm in ${ED_ARMS:-fuse direct}; do one "$name" "$profile" "$arm" "$@"; done
}

# selfcheck CASE: with a fault planted on the fuse arm, the check that looks for
# that fault must fail. A case that is red for another reason does not count.
selfcheck() {
  local name="$1" flags=() seen='.numbers.planted_fault_caught == true'
  case "$name" in
    busy) seen='any(.checks[]; .name == "no leaked handles" and (.ok | not))' ;;
    flags) seen='any(.checks[]; .name == "same arguments on a fast link" and (.ok | not))' ;;
    pins) seen='any(.checks[]; .name == "the pinned set stayed cached in one session" and (.ok | not))' ;;
    replace) flags=(-settle 15s) ;;
    rename) seen='.numbers.s_per_rename >= 3' ;; # the table compares the arms
    spool) flags=(-spool-gb 3) ;;
  esac
  one "$name" lan fuse "${flags[@]}" -break
  tail -n 1 "$OUT/results.jsonl" | jq -e "$seen" >/dev/null || die "$name did not see its planted fault"
}

remember() { mkdir -p "$HERE/results" "$OUT"; printf '%s\n' "$OUT" > "$HERE/results/last"; }

summary() {
  if [ $# -gt 0 ]; then "$BIN/edlab" summary "$@"; else "$BIN/edlab" summary "$OUT/results.jsonl"; fi
}

cmd="${1:-}"; shift || true
case "$cmd" in
  up) up ;;
  build) build; log "built" ;;
  probe) build_probe ;; # only the lab's own programs
  case)
    [ $# -ge 1 ] || die "usage: run.sh case NAME [lan|abroad] [fuse|direct] [flags]"
    name="$1" profile="${2:-lan}" arm="${3:-}"
    shift $(( $# < 3 ? $# : 3 ))
    remember; shape "$profile"
    case "$arm" in
      fuse|direct) one "$name" "$profile" "$arm" "$@" ;;
      "") both "$name" "$profile" "$@" ;;
      *) both "$name" "$profile" "$arm" "$@" ;;
    esac
    summary ;;
  all)
    profile="${1:-lan}"
    remember; shape "$profile"
    names="$LAN_CASES"; [ "$profile" = lan ] || names="$ABROAD_CASES"
    for name in $names; do both "$name" "$profile"; done
    summary ;;
  long)
    profile="${1:-lan}"
    remember; shape "$profile"
    if [ "$profile" = lan ]; then both kill lan -long; else both rename abroad -long; fi
    summary ;;
  selfcheck)
    remember; shape lan
    for name in $LAN_CASES; do selfcheck "$name"; done
    summary ;;
  summary) summary "$@" ;;
  down)
    for arm in fuse direct; do
      docker exec "$P-$arm" sh -c 'umount -f -l /vol; pkill -9 jm5; pkill -9 jmapp; umount -l /mate; pkill -9 juicefs' >/dev/null 2>&1 || true
      docker rm -f -v "$P-$arm" >/dev/null 2>&1 || true
    done
    "$LAB" down ;;
  *) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
