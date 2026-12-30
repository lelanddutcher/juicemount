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
#   run.sh power [ROUNDS]         a power cut during copies and saves (needs
#                                 sudo for a disk that logs its writes)
#   run.sh power last [CALL...]   the cut at once after one call returned:
#                                 file save mkdir rename remove date mode
#   run.sh power alone [ROUNDS]   the cut in the middle of one large copy, with no
#                                 other work on the machine
#   run.sh power half [ROUNDS]    the cut in the middle of a save in place over a
#                                 file of 50 MB that the server has (20)
#   run.sh summary [FILE...]      the table of $ED_OUT/results.jsonl
#   run.sh link PROFILE           change only the link (for a case with -link-later)
#   run.sh down                   remove every container, network and volume
#
# Cases: rewrite kill busy flags pins replace rename spool freeze linkdown
# restart, and by themselves pinchange, folders, reopen, offlinesave, offlinemove,
# offlinefolders, offlinerandom, onlinecost,
# cutduringsave, writeaftercut, cutduringchanges, begunupload, manysaves, saveinplace,
# killsave, killhalf, longcopy, inside, insidekill, newdatabase, oldnumber, openproject,
# opencold, farfolder, farmove, besidefetch, killread, largesave, largekill, largecut,
# insidespeed and insidedate (README.md says what each checks).
# saveinplace and longcopy also take the link thin-far (10 Mbit/s, 200 ms), the large
# ones far-20 (20 Mbit/s, 200 ms), and farfolder, farmove, besidefetch and killread far-100 (100 Mbit/s, 200 ms).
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
    && CGO_ENABLED=0 go build -trimpath -o "$BIN/juicemount-mount-probe" ./test/engine-direct-lab/mountprobe \
    && CGO_ENABLED=0 go build -trimpath -o "$BIN/powercut" ./test/engine-direct-lab/powercut)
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

# client_image: the image of the remote lab's own client. Another lab on this
# machine can build the image again under the same name; the id is then gone,
# and the name leads to the new one. ED_CLIENT_IMAGE names one to use instead.
client_image() {
  local cid image
  cid="$("$LAB" _cid client)"
  image="$(docker inspect --format '{{.Image}}' "$cid")"
  docker image inspect "$image" >/dev/null 2>&1 || image="$(docker inspect --format '{{.Config.Image}}' "$cid")"
  printf '%s' "${ED_CLIENT_IMAGE:-$image}"
}

client() { # client ARM ADDRESS
  local arm="$1" ip="$2" name="$P-$1" volumes=(-v "$BIN:/lab/bin:ro")
  # The power cut keeps the server's state on its own disk (power_round).
  if [ -n "${POWER_DIR:-}" ]; then volumes+=(-v "$POWER_DIR/mnt:/var/ed" -v "$POWER_DIR/out:/var/ed-power"); fi
  docker rm -f -v "$name" >/dev/null 2>&1 || true
  docker run -d --init --name "$name" --hostname "mac-$arm" --network "${P}_remote" --ip "$ip" \
    --cap-add NET_ADMIN --cap-add SYS_ADMIN --cap-add SYS_PTRACE --cap-add SYS_RESOURCE --device /dev/fuse --security-opt apparmor:unconfined \
    "${volumes[@]}" \
    -e ED_PROXY="$JMLAB_PROXY_IP" -e ED_SILO="$JMLAB_SILO_IP" -e ED_NAS_SUBNET="$JMLAB_NAS_SUBNET" -e ED_PRINCIPAL="lab-$arm" \
    --entrypoint sleep "$(client_image)" infinity >/dev/null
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
  : > "$OUT/$label.log"
  case " $* " in *" -link-later "*) "$LAB" shape lan >/dev/null; later "$profile" "$arm" "$OUT/$label.log" & ;; esac
  line="$(docker exec "$P-$arm" /lab/bin/edlab case -name "$name" -profile "$profile" -arm "$arm" "$@" 2>"$OUT/$label.log")" || status=$?
  if [ -z "$line" ]; then tail -n 5 "$OUT/$label.log" >&2; die "$label: no result"; fi
  printf '%s\n' "$line" >> "$OUT/results.jsonl"
  docker cp -q "$P-$arm:/var/ed-logs" "$OUT/$label.logs" >/dev/null 2>&1 || true
  log "$name $profile $arm: $([ "$status" = 0 ] && echo pass || echo FAIL)"
  return 0
}

# later PROFILE ARM LOG: a case with -link-later makes its files on the near link and
# says READY. Then the link gets its profile, and the case goes on.
later() {
  local i
  for i in $(seq 6000); do
    if grep -q 'READY: change the link' "$3" 2>/dev/null; then
      "$LAB" shape "$1" >/dev/null && docker exec "$P-$2" touch /var/ed-link-changed
      return
    fi
    sleep 0.2
  done
}

# far-100 (100 Mbit/s, 200 ms) is for farfolder, farmove, killread, and longcopy
# with a pause in a large file (-mb 512 -part 1001 -pauses 1 -pause 40s).
shape() {
  case "$1" in lan|abroad|thin-far|far-20|far-100|mid) ;; *) die "the link is lan, mid, abroad, thin-far, far-20 or far-100" ;; esac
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

# power ROUNDS: the power cut. The server's state (database, saves that wait,
# cache) is on a disk that logs every write (dm-log-writes). A writer copies and
# saves; at a moment of chance the log gets a mark and everything is ended.
# powercut builds the disk as a cut at the mark leaves it: no write after the
# last flush before it. The server starts on that disk with another boot id, as
# after a start of the machine, and powercheck looks for every call that had
# returned. Needs sudo without a password for losetup, dmsetup, mkfs and mount.
# The disk and its log are sparse files of 64 GB in ED_POWER_DIR (default: the
# lab's state folder): the server wants 20 GB free for saves that wait.
power_down() { # ends a round's devices, whatever state they are in
  local dir="${ED_POWER_DIR:-$STATE/power}" dev="jm-power-$P" loop
  docker rm -f -v "$P-direct" >/dev/null 2>&1 || true
  sudo -n umount "$dir/mnt" 2>/dev/null || sudo -n umount -l "$dir/mnt" 2>/dev/null || true
  sudo -n dmsetup remove "$dev" 2>/dev/null || true
  for loop in $(sudo -n losetup -a | grep -F "$dir/" | cut -d: -f1); do sudo -n losetup -d "$loop" || true; done
  rm -f "$dir"/disk.img "$dir"/log.img "$dir"/replay.img
}

power_round() { # [LAST]: with LAST, one writer, and the cut comes at once after its call LAST
  local dir="${ED_POWER_DIR:-$STATE/power}" dev="jm-power-$P" name="$P-direct" disk log replay cut_ns wait_s sectors told last="${1:-}"
  power_down
  mkdir -p "$dir/mnt" "$dir/out"
  rm -f "$dir/out/"*
  truncate -s "${ED_POWER_DISK_GB:-64}G" "$dir/disk.img"
  truncate -s "${ED_POWER_LOG_GB:-64}G" "$dir/log.img"
  disk="$(sudo -n losetup --show -f "$dir/disk.img")"
  log="$(sudo -n losetup --show -f "$dir/log.img")"
  sectors="$(sudo -n blockdev --getsz "$disk")"
  sudo -n dmsetup create "$dev" --table "0 $sectors log-writes $disk $log"
  sudo -n mkfs.ext4 -q "/dev/mapper/$dev"
  sudo -n mount "/dev/mapper/$dev" "$dir/mnt"

  POWER_DIR="$dir" client direct "$NET.20.22"
  principals
  docker exec -d "$name" sh -c "/lab/bin/edlab case -name powerwrite -arm direct -profile lan -journal /var/ed-power/journal ${last:+-then $last} >/var/ed-power/write.out 2>/var/ed-power/write.log"
  if [ "$last" = alone ]; then
    # The cut comes in the middle of the copy, soon after one of its COMMITs.
    for _ in $(seq 1200); do [ "$(grep -c '"ph":"C"' "$dir/out/journal" 2>/dev/null || true)" -ge $((2 + RANDOM % 6)) ] 2>/dev/null && break; sleep 0.05; done
    grep -q '"ph":"C"' "$dir/out/journal" || die "the copy sent no COMMIT"
    sleep "0.$((RANDOM % 10))"
  elif [ -n "$last" ]; then
    # The cut comes at once after the last call returned, before anything
    # else can flush the disk.
    for _ in $(seq 2400); do grep -q '"ph":"Q"' "$dir/out/journal" 2>/dev/null && break; sleep 0.05; done
    grep -q '"ph":"Q"' "$dir/out/journal" || die "the writer did not reach its last call"
  else
    # The cut comes when work is under way, at a moment of chance.
    wait_s=$(( ${ED_POWER_MIN_S:-25} + RANDOM % ${ED_POWER_SPREAD_S:-20} ))
    for _ in $(seq 120); do
      told="$(grep -c '"ph":"A"' "$dir/out/journal" 2>/dev/null || true)"
      [ "${told:-0}" -ge 3 ] && break
      sleep 1
    done
    sleep "$wait_s"
  fi
  cut_ns="$(date +%s%N)"
  sudo -n dmsetup message "$dev" 0 mark cut
  # The disk of the cut is decided. What follows only ends the processes, and
  # in this order: the writer ends while the server still answers and has its
  # link, because the kernel flushes the writer's open files at its end and
  # waits for ever for a server that is gone or cannot answer; then the mount,
  # then the server. An upload that ends in these seconds is on the servers
  # and not in the disk of the cut, as when the power goes after an upload and
  # before the note of it reaches the disk.
  docker exec "$name" sh -c 'pkill -9 edlab
    for i in $(seq 600); do pgrep -x edlab >/dev/null || break; sleep 0.2; done
    timeout 30 umount /vol || umount -f -l /vol
    pkill -9 jm5; pkill -9 juicefs; umount -l /mate' >/dev/null 2>&1 || true
  docker rm -f -v "$name" >/dev/null 2>&1 || true
  sudo -n umount "$dir/mnt" || sudo -n umount -l "$dir/mnt"
  sudo -n dmsetup remove --retry "$dev"
  sudo -n losetup -d "$disk"
  sudo -n losetup -d "$log"
  truncate -s "${ED_POWER_DISK_GB:-64}G" "$dir/replay.img"
  "$BIN/powercut" "$dir/log.img" "$dir/replay.img" cut 2>&1 | tee -a "$OUT/power.log" >&2
  rm -f "$dir/disk.img" "$dir/log.img"
  replay="$(sudo -n losetup --show -f "$dir/replay.img")"
  sudo -n mount "$replay" "$dir/mnt"

  POWER_DIR="$dir" client direct "$NET.20.22"
  principals
  # Another boot: the server must not trust what was only in memory.
  docker exec "$name" sh -c 'cat /proc/sys/kernel/random/uuid > /var/boot-id && mount --bind /var/boot-id /proc/sys/kernel/random/boot_id'
  cp "$dir/out/journal" "$OUT/power-journal-$(date +%H%M%S).jsonl"
  one powercheck lan direct -journal /var/ed-power/journal -cut "$cut_ns" ${last:+-then "$last"}
  power_down
}

power() { # ROUNDS | last [CALL...] | alone [ROUNDS] | half [ROUNDS]
  local rounds="${1:-5}" i calls
  sudo -n true 2>/dev/null || die "power needs sudo without a password (losetup, dmsetup, mkfs, mount)"
  sudo -n modprobe dm-log-writes 2>/dev/null || true
  mkdir -p "$OUT"
  if [ "$rounds" = alone ]; then
    for i in $(seq "${2:-3}"); do log "power cut in the middle of one copy, $i"; power_round alone; done
  elif [ "$rounds" = half ]; then
    for i in $(seq "${2:-20}"); do log "power cut in the middle of a save in place, $i"; power_round half; done
  elif [ "$rounds" = last ]; then
    shift
    calls=("$@")
    [ "${#calls[@]}" -gt 0 ] || calls=(file save mkdir rename remove date mode)
    for i in "${calls[@]}"; do log "power cut at once after: $i"; power_round "$i"; done
  else
    for i in $(seq "$rounds"); do log "power cut $i of $rounds"; power_round; done
  fi
  client direct "$NET.20.22"
  principals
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
  power)
    remember; shape lan
    power "${@:-5}"
    summary ;;
  selfcheck)
    remember; shape lan
    for name in $LAN_CASES; do selfcheck "$name"; done
    summary ;;
  summary) summary "$@" ;;
  link) shape "${1:-lan}"; log "the link is ${1:-lan}" ;; # only the link, for a case with -link-later
  down)
    for arm in fuse direct; do
      docker exec "$P-$arm" sh -c 'umount -f -l /vol; pkill -9 jm5; pkill -9 jmapp; umount -l /mate; pkill -9 juicefs' >/dev/null 2>&1 || true
      docker rm -f -v "$P-$arm" >/dev/null 2>&1 || true
    done
    "$LAB" down ;;
  *) sed -n '2,31p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
