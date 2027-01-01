#!/usr/bin/env bash
# Offline tests for juicemount-setup.sh. No Docker daemon, network, ZFS or
# TrueNAS is contacted: docker, curl, zfs, zpool and midclt are fakes that log
# their calls. The end-to-end run against real Docker is the CI job
# `setup-e2e` in .github/workflows/ci.yml.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
SCRIPT="$HERE/juicemount-setup.sh"
SERVER="$(cd "$HERE/.." && pwd)"
WORK="$(mktemp -d)"
LISTENER=""
trap '[ -z "$LISTENER" ] || kill "$LISTENER" 2>/dev/null; rm -rf "$WORK"' EXIT
export FAKE_LOG="$WORK/calls.log" FAKE_DIR="$WORK/fake" FAKE_SERVER="$SERVER"
export FAKE_COMMIT=1111111111111111111111111111111111111111
mkdir -p "$WORK/bin" "$FAKE_DIR" "$WORK/proc"
# The machine: one real disk, 64 GB of memory, FUSE (tests 32-35 change it).
echo '/dev/sda1 / ext4 rw 0 0' > "$WORK/proc/mounts"
echo 'MemTotal:       67108864 kB' > "$WORK/proc/meminfo"
printf 'nodev\tfuse\n' > "$WORK/proc/filesystems"
export JM_SETUP_PROC="$WORK/proc" JM_SETUP_FUSE_DEV=/dev/null

pass=0
ok() { pass=$((pass + 1)); printf 'ok %d - %s\n' "$pass" "$1"; }
fail() { printf 'not ok - %s\n' "$1" >&2; [ -f "$WORK/err" ] && sed 's/^/# /' "$WORK/err" >&2; exit 1; }

# ---- fixtures -----------------------------------------------------------
hex64() { printf "$1%.0s" {1..64}; }
write_release() { # env-manager-char env-farm-char version
  {
    echo "JM_MANAGER_DIGEST=sha256:$(hex64 "$1")"
    echo "JM_FARM_DIGEST=sha256:$(hex64 "$2")"
    echo "JM_FARM_RENDER_DIGEST=sha256:$(hex64 c)"
    echo "JM_RESPPROXY_DIGEST=sha256:$(hex64 d)"
  } > "$FAKE_DIR/server-images.env"
  cat > "$FAKE_DIR/release-manifest.json" <<JSON
{
  "build_number": "99",
  "commit": "$FAKE_COMMIT",
  "server_images": {
    "JM_FARM_DIGEST": {
      "digest": "sha256:$(hex64 b)",
      "source_commit": "$FAKE_COMMIT"
    },
    "JM_FARM_RENDER_DIGEST": {
      "digest": "sha256:$(hex64 c)"
    },
    "JM_MANAGER_DIGEST": {
      "digest": "sha256:$(hex64 a)"
    },
    "JM_RESPPROXY_DIGEST": {
      "digest": "sha256:$(hex64 d)"
    }
  },
  "version": "${3:-9.9.9}"
}
JSON
  (cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
}

# ---- fakes --------------------------------------------------------------
cat > "$WORK/bin/curl" <<'SH'
#!/usr/bin/env bash
# Fake curl: release assets from $FAKE_DIR, repository files at
# $FAKE_COMMIT from $FAKE_SERVER, the Manager probe answers $FAKE_HTTP.
printf 'curl %s\n' "$*" >> "$FAKE_LOG"
out="" url="" fmt=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -w) fmt="$2"; shift 2 ;;
    -m|-H|--proto|--retry) shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
raw="https://raw.githubusercontent.com/lelanddutcher/juicemount/$FAKE_COMMIT/"
case "$url" in
  http://127.0.0.1:*) cat >/dev/null; printf '%s' "${FAKE_HTTP:-200}"; exit 0 ;;
  */releases/*/SHA256SUMS) src="$FAKE_DIR/SHA256SUMS" ;;
  */releases/*/server-images.env) src="$FAKE_DIR/server-images.env" ;;
  */releases/*/release-manifest.json) src="$FAKE_DIR/release-manifest.json" ;;
  "${raw}server/scripts/juicemount-setup.sh")
    if [ -n "${FAKE_OLD_RELEASE:-}" ]; then printf 404; else printf 200; fi; exit 0 ;;
  "${raw}server/"*) src="$FAKE_SERVER/${url#"${raw}server/"}" ;;
  *) echo "fake curl: unexpected $url" >&2; [ -z "$fmt" ] || printf 000; exit 22 ;;
esac
[ -f "$src" ] || exit 22
cp "$src" "$out"
SH

cat > "$WORK/bin/docker" <<'SH'
#!/usr/bin/env bash
# Fake docker. $FAKE_DIR/running holds the project folder once `up` ran.
printf 'docker %s\n' "$*" >> "$FAKE_LOG"
case "$1" in
  info) exit 0 ;;
  ps)
    case "$*" in
      *com.docker.compose.service=redis*) [ ! -f "$FAKE_DIR/running" ] || [ -n "${FAKE_NO_REDIS:-}" ] || echo cid-redis ;;
      *) [ -f "$FAKE_DIR/running" ] && echo cid-1 ;;
    esac
    [ "$*" != "ps -aq" ] || [ -z "${FAKE_OTHER:-}" ] || echo cid-other
    exit 0 ;;
  cp)
    # docker cp <id>:/run/jm-redis/users.acl -  -> a tar stream of the file
    [ -n "${FAKE_RENDERED_ACL:-}" ] || exit 1
    t="$(mktemp -d)"; printf '%s\n' "$FAKE_RENDERED_ACL" > "$t/users.acl"
    tar -cf - -C "$t" users.acl; rm -rf "$t"; exit 0 ;;
  inspect)
    case "$*" in
      *working_dir*) cat "$FAKE_DIR/running" ;;
      *config-hash*)
        if [ "${*: -1}" = cid-redis ]; then echo "${FAKE_HAVE_HASH_REDIS:-hash-1}"; else echo "${FAKE_HAVE_HASH:-hash-1}"; fi ;;
      *State.Running*) echo "${FAKE_REDIS_RUNNING:-true}" ;;
      *Config.Image*)
        for id in "${@:4}"; do
          case "$id" in
            cid-1) echo 'juicemount|ghcr.io/lelanddutcher/juicemount-manager@sha256:x|/ours' ;;
            cid-other) printf '%s\n' "$FAKE_OTHER" ;;
          esac
        done ;;
      *ExitCode*) [ "${*: -1}" = cid-juicefs-init ] && echo "${FAKE_INIT_EXIT:-0}" || echo 0 ;;
    esac
    exit 0 ;;
  compose) ;;
  *) exit 0 ;;
esac
shift
if [ "$1" = version ]; then [ "${2:-}" != --short ] || echo "${FAKE_COMPOSE_VERSION:-5.0.0}"; exit 0; fi
for v in JM_ADMIN_KEY COMPOSE_PROFILES COMPOSE_FILE JM_RESPPROXY_MODE JM_AUDIT JM_OBJ_PER_MAC_SERVER JM_SMART_FOLDERS; do
  [ -z "${!v+x}" ] || echo "LEAK $v" >> "$FAKE_LOG"
done
files=() dir="" envf=""
while [ $# -gt 0 ]; do
  case "$1" in
    --project-name) shift 2 ;;
    --project-directory) dir="$2"; shift 2 ;;
    --env-file) envf="$2"; shift 2 ;;
    -f) files+=("$2"); shift 2 ;;
    *) break ;;
  esac
done
cmd="$1"; shift
case "$cmd $*" in
  "config --quiet")
    grep -q '^JM_ADMIN_KEY=.\{32,\}$' "$envf" || { echo 'required variable JM_ADMIN_KEY is missing' >&2; exit 1; } ;;
  "config --images")
    grep -h '^[[:space:]]*image:' "${files[@]}" | sed 's/^[[:space:]]*image:[[:space:]]*//' |
      sed 's/\${\(JM_[A-Z_]*_DIGEST\):?[^}]*}/<\1>/' | while read -r img; do
        case "$img" in *'<'*'>'*)
          k="${img#*<}"; k="${k%>*}"; v="$(sed -n "s/^$k=//p" "$envf")"; img="${img%%<*}$v" ;;
        esac
        echo "$img"
      done ;;
  "config --hash *") printf 'juicemount-manager hash-1\nredis hash-1\n' ;;
  "config ")
    grep -v '^[[:space:]]*#' "${files[0]}" | sed -n 's/^[[:space:]]*- \([./][^:]*\):.*/\1/p' | while read -r s; do
      case "$s" in ./*) s="$dir/${s#./}" ;; esac
      echo "        source: $s"
    done
    printf '      - mode: ingress\n        target: 80\n        published: "%s"\n        protocol: %s\n' "${FAKE_PORT:-1}" "${FAKE_PORT_PROTO:-tcp}"
    # What Compose renders from sysctls/environment in the files (test 4b).
    [ -z "${FAKE_CONFIG_EXTRA:-}" ] || printf '%b\n' "$FAKE_CONFIG_EXTRA" ;;
  "exec -T minio "*)
    [ -n "${FAKE_BUCKET:-}" ] || exit 1
    printf '{\n "Op": "info",\n "status": "success",\n "url": "r/zpool",\n "versioning": {\n  "status": "%s"\n }\n}\n' "$FAKE_BUCKET" ;;
  "exec -T juicefs "*)
    [ -n "${FAKE_TRASH:-}" ] || exit 1
    printf '{\n  "Setting": {\n    "TrashDays": %s,\n    "Storage": "minio"\n  },\n  "Stat": {\n    "UsedSpace": 5,\n    "TrashFileCount": 3,\n    "TrashFileSize": %s,\n    "TrashSliceSize": 0\n  }\n}\n' "${FAKE_TRASH#* }" "${FAKE_TRASH% *}" ;;
  "pull --quiet") [ "${FAKE_FAIL:-}" = pull ] && { echo 'pull denied' >&2; exit 1; }; exit 0 ;;
  "up -d")
    if [ "${FAKE_FAIL:-}" = up ]; then echo 'juicefs-init did not complete successfully' >&2; exit 1; fi
    if [ "${FAKE_FAIL:-}" = up-once ] && [ ! -f "$FAKE_DIR/up-failed-once" ]; then
      : > "$FAKE_DIR/up-failed-once"
      echo 'juicefs-init did not complete successfully' >&2; exit 1
    fi
    printf '%s\n' "$dir" > "$FAKE_DIR/running" ;;
  "ps -aq "*) echo "cid-${*: -1}" ;;
  "port juicemount-manager 8080")
    [ "${FAKE_PORT_FAIL:-}" = 1 ] && { echo 'container juicemount-manager is not running' >&2; exit 1; }
    echo 0.0.0.0:30190 ;;
  logs*) echo '[precheck-3] empty object key' ;;
esac
exit 0
SH

# Setup needs root for ZFS; the fake root lives in its own folder so a test
# can leave it out.
mkdir -p "$WORK/bin-root"
cat > "$WORK/bin-root/id" <<'SH'
#!/usr/bin/env bash
if [ "${1:-}" = -u ]; then echo 0; else exec /usr/bin/id "$@"; fi
SH
chmod +x "$WORK/bin-root/id"
cat > "$WORK/bin/midclt" <<'SH'
#!/usr/bin/env bash
exit 0
SH
cat > "$WORK/bin/zpool" <<'SH'
#!/usr/bin/env bash
# Fake pools: boot-pool (largest, must be skipped), tank, big.
printf 'zpool %s\n' "$*" >> "$FAKE_LOG"
pools="boot-pool tank big"
case "$*" in
  "list -Hp -o name,free") printf 'boot-pool 9000000000000\ntank 100\nbig 5000\n' ;;
  "list -H -o name") printf '%s\n' $pools ;;
  "list -H -o name "*) [[ " $pools " == *" ${*: -1} "* ]] ;;
  "list -Hp -o size "*) echo 7000000000000 ;;
  *) exit 1 ;;
esac
SH
cat > "$WORK/bin/zfs" <<'SH'
#!/usr/bin/env bash
# Fake datasets in $FAKE_DIR/datasets; dataset N is mounted at
# $FAKE_DIR/mnt/N. $FAKE_UNMOUNTED / $FAKE_LOCKED name one dataset.
printf 'zfs %s\n' "$*" >> "$FAKE_LOG"
db="$FAKE_DIR/datasets"; touch "$db"
known() { case "$1" in boot-pool|tank|big) return 0 ;; esac; grep -qx "$1" "$db"; }
state() { # name [with acltype]
  local m=yes k=- a=posix
  [ "$1" != "${FAKE_UNMOUNTED:-}" ] || m=no
  [ "$1" != "${FAKE_LOCKED:-}" ] || { m=no; k=unavailable; }
  [ "$1" != "${FAKE_NFSV4:-}" ] || a=nfsv4
  if [ -n "${2:-}" ]; then printf '%s\t%s\t%s\t%s\n' "$1" "$m" "$k" "$a"; else printf '%s\t%s\t%s\n' "$1" "$m" "$k"; fi
}
n="${*: -1}"
case "$*" in
  "get -H -o value mountpoint "*) known "$n" && echo "$FAKE_DIR/mnt/$n" ;;
  "list -H -o name "*) known "$n" ;;
  "list -H -o name,mounted,keystatus -d 0 "*) known "$n" && state "$n" ;;
  "get -H -o value aclmode "*) [ -z "${FAKE_NO_ACLMODE:-}" ] && known "$n" && echo discard ;;
  "list -H -o name,mounted,keystatus,acltype -r "*)
    known "$n" || exit 1
    state "$n" a; grep "^$n/" "$db" | while read -r c; do state "$c" a; done ;;
  "list -H -o name,mounted,keystatus -r "*)
    known "$n" || exit 1
    state "$n"; grep "^$n/" "$db" | while read -r c; do state "$c"; done ;;
  "create -p "*) echo "$n" >> "$db"; mkdir -p "$FAKE_DIR/mnt/$n"; chmod g+s "$FAKE_DIR/mnt/$n" ;;
  *) exit 1 ;;
esac
SH
cat > "$WORK/bin/df" <<'SH'
#!/usr/bin/env bash
# Fake df -Pk: $FAKE_DF is "size used available" in KiB (default 1 TB).
set -- ${FAKE_DF:-1000000000 100000000 900000000}
printf 'Filesystem 1024-blocks Used Available Capacity Mounted on\nx %s %s %s 10%% /\n' "$1" "$2" "$3"
SH
# docker runs under the setup's `env -i`, so every fake reads its settings
# from a file the run helpers write (the FAKE_* variables of that run).
cat > "$WORK/bin/modinfo" <<'SH'
#!/usr/bin/env bash
# Fake modinfo: the modules named in $FAKE_MODULES exist.
printf 'modinfo %s\n' "$*" >> "$FAKE_LOG"
case " ${FAKE_MODULES:-} " in *" $1 "*) echo "filename: /lib/modules/$1.ko"; exit 0 ;; esac
echo "modinfo: ERROR: Module $1 not found." >&2; exit 1
SH

for f in "$WORK/bin/"*; do sed -i "2i . '$WORK/fake.env'" "$f"; done
chmod +x "$WORK/bin/"*
PLAIN="$WORK/bin-plain"
mkdir -p "$PLAIN"
for t in curl docker modinfo df; do ln -sf "$WORK/bin/$t" "$PLAIN/$t"; done

# run: TrueNAS fakes on PATH. run_plain: a plain Docker host.
# %q, not `export -p`: bash 3.2 writes a multi-line value that no shell reads back.
save_fakes() { local v; for v in $(compgen -e FAKE_); do printf 'export %s=%q\n' "$v" "${!v}"; done > "$WORK/fake.env"; }
run() {
  save_fakes
  set +e
  PATH="$WORK/bin-root:$WORK/bin:$PATH" setsid bash "$SCRIPT" --host nas.example "$@" > "$WORK/out" 2> "$WORK/err" < /dev/null
  rc=$?
  set -e
}
run_plain() {
  save_fakes
  set +e
  PATH="$PLAIN:$PATH" setsid bash "$SCRIPT" --host nas.example "$@" > "$WORK/out" 2> "$WORK/err" < /dev/null
  rc=$?
  set -e
}
reset() {
  rm -rf "$FAKE_DIR" "$WORK/data"; mkdir -p "$FAKE_DIR"; : > "$FAKE_LOG"; write_release a b
  unset FAKE_FAIL FAKE_HTTP FAKE_INIT_EXIT FAKE_OLD_RELEASE FAKE_OTHER FAKE_PORT FAKE_PORT_PROTO FAKE_HAVE_HASH FAKE_UNMOUNTED FAKE_LOCKED FAKE_COMPOSE_VERSION
  unset FAKE_NO_REDIS FAKE_RENDERED_ACL FAKE_HAVE_HASH_REDIS FAKE_REDIS_RUNNING FAKE_NFSV4 FAKE_NO_ACLMODE FAKE_PORT_FAIL
}
envval() { sed -n "s/^$2=//p" "$1"; }
secrets_of() { grep -E '^(JM_ADMIN_KEY|MINIO_ROOT_PASSWORD|JM_[A-Z_]*_PASSWORD|JM_OBJ_[A-Z]*_SECRET_KEY)=' "$1"; }
nothing_written() { [ ! -e "$1" ] && ! grep -q 'compose .* up\|zfs create' "$FAKE_LOG"; }
D="$WORK/data"

# 1. Fresh install in a folder: files from the release's commit, digests
#    from its manifest; a caller's compose variables never reach compose.
reset
JM_ADMIN_KEY=caller-value-must-not-reach-compose-000000 COMPOSE_PROFILES=per-mac COMPOSE_FILE=/x.yml \
  JM_RESPPROXY_MODE=enforce JM_AUDIT=on JM_OBJ_PER_MAC_SERVER=1 JM_SMART_FOLDERS=on run_plain --yes --dir "$D"
[ "$rc" = 0 ] || fail "fresh install exits 0 (rc=$rc)"
[ "$(wc -l < "$WORK/out")" = 2 ] || fail "stdout is exactly two lines"
grep -qx 'Manager URL:  http://nas.example:30190' "$WORK/out" || fail "Manager URL line"
key="$(sed -n 's/^Sign-in key:  //p' "$WORK/out")"
[[ "$key" =~ ^[0-9a-f]{32}$ ]] || fail "sign-in key is 32 hex characters"
ok "fresh install prints exactly the Manager URL and the sign-in key"

grep -q "raw.githubusercontent.com/lelanddutcher/juicemount/$FAKE_COMMIT/server/docker-compose.yml" "$FAKE_LOG" &&
  ! grep -q 'juicemount/main/' "$FAKE_LOG" || fail "files come from the release commit, not main"
ok "compose and every mounted file come from the manifest's commit"

! grep -q LEAK "$FAKE_LOG" || fail "a caller variable reached docker compose: $(grep LEAK "$FAKE_LOG" | sort -u | tr '\n' ' ')"
ok "the caller's environment (COMPOSE_*, JM_*) never reaches docker compose"

E="$D/compose/.env"
[ "$(stat -c %a "$D/compose")" = 700 ] && [ "$(stat -c %a "$E")" = 600 ] || fail "compose dir 0700, .env 0600"
[ "$(envval "$E" JM_ADMIN_KEY)" = "$key" ] || fail "printed key is the stored key"
for kv in MINIO_ROOT_PASSWORD:40 JM_REDIS_PROXY_PASSWORD:64 JM_PROXY_FARM_PASSWORD:64 JM_PROXY_MANAGER_PASSWORD:64 \
  JM_PROXY_BG_PASSWORD:64 JM_PROXY_WEBDAV_PASSWORD:64 JM_PROXY_ADMIN_PASSWORD:64 JM_OBJ_CLIENT_SECRET_KEY:40 JM_OBJ_GC_SECRET_KEY:40; do
  v="$(envval "$E" "${kv%%:*}")"
  [[ "$v" =~ ^[0-9a-f]+$ ]] && [ ${#v} = "${kv##*:}" ] || fail "${kv%%:*} is ${kv##*:} hex characters"
done
[ "$(secrets_of "$E" | cut -d= -f2 | sort | uniq -d)" = "" ] || fail "every secret is distinct"
[ "$(envval "$E" JM_MANAGER_DIGEST)" = "sha256:$(hex64 a)" ] && [ "$(envval "$E" JM_FARM_DIGEST)" = "sha256:$(hex64 b)" ] || fail "digests from the release"
[ "$(envval "$E" JM_SETUP_RELEASE)" = 9.9.9 ] && [ "$(envval "$E" JM_SETUP_COMMIT)" = "$FAKE_COMMIT" ] || fail "release and commit recorded"
[[ "$(envval "$E" JM_FARM_STORAGE_CAPACITY_BYTES)" =~ ^[1-9][0-9]*$ ]] || fail "capacity is a positive integer"
[ "$(envval "$E" JM_FARM_NODE_META_URL)" = 'redis://farm@nas.example:30179/1' ] || fail "farm node URL is user@host only"
ok "secrets have the lengths the stack requires; digests, release and commit recorded; file modes"

v="$(envval "$E" JM_OBJ_KEYADMIN_SECRET_KEY)"
[[ "$v" =~ ^[0-9a-f]{40}$ ]] || fail "JM_OBJ_KEYADMIN_SECRET_KEY is 40 hex characters"
[ "$(envval "$E" JM_OBJ_PER_MAC_SERVER)" = 1 ] && [ "$(envval "$E" JM_OBJ_PER_MAC)" = 1 ] || fail "a new install has both per-Mac switches on"
[ "$(envval "$E" COMPOSE_PROFILES)" = per-mac ] || fail "a new install enables the per-mac profile (minio-keyd) in its .env"
[ "$(envval "$E" JM_OBJ_VERSIONING)" = on ] && [ -z "$(envval "$E" JM_OBJ_VERSIONING_EXPIRE_DAYS)" ] || fail "a new install turns bucket versioning on and leaves the 8-day default"
grep -q -- "--env-file $D/compose/.env .* up -d" "$FAKE_LOG" || fail "compose reads the per-mac profile from the install's .env"
! grep -rq "$v" "$WORK/data/compose/.env.new"* 2>/dev/null || fail "no stray .env copy"
ok "a new install has per-Mac object keys on: both switches, its own key admin secret, minio-keyd's profile"

C="$D/compose/docker-compose.yml"
grep -v '^[[:space:]]*#' "$C" > "$WORK/active.yml"
! grep -q '/mnt/zSSD\|/mnt/storage0' "$WORK/active.yml" || fail "no sample path left"
grep -q -- "- $D/redis:/data" "$C" && grep -q -- "- $D/import:/sources/import:ro" "$C" || fail "paths rendered into the data folder"
for f in redis.conf redis.acl minio/provision-object-keys.sh minio/jm-gc-policy.json; do cmp -s "$SERVER/$f" "$D/compose/$f" || fail "$f copied"; done
diff <(grep -v '^[[:space:]]*-.*:/' "$SERVER/docker-compose.yml" | grep -v '/mnt/zSSD') \
     <(grep -v '^[[:space:]]*-.*:/' "$C" | grep -v "$D") > /dev/null || fail "only host paths differ from the canonical compose"
for s in bucket redis cache manager-state respproxy objkeys headscale juicefarm-state import compose/overlays; do [ -d "$D/$s" ] || fail "$s created"; done
[ -x "$D/compose/jm-compose" ] || fail "compose wrapper installed"
grep -q SSH_AUTH_SOCK "$D/compose/jm-compose" || fail "wrapper keeps SSH_AUTH_SOCK for ssh:// Docker hosts"
[ "$(stat -c %a "$D")" = 700 ] || fail "data root is 0700 (was $(stat -c %a "$D"))"
[ "$(envval "$E" JM_SETUP_COMPOSE_VERSION)" = 5.0.0 ] || fail "compose version recorded"
grep -q '^  Ports:     1/tcp $' "$WORK/err" || fail "plan shows the ports the compose publishes"
ok "compose rendered (only host paths change), mounted files copied, folders and wrapper created"

# 2. Re-runs: nothing regenerated, same key, nothing downloaded.
sum="$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.conf minio/*)"
: > "$FAKE_LOG"
run_plain --dir "$D"
[ "$rc" = 0 ] || fail "re-run exits 0 (rc=$rc)"
[ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.conf minio/*)" = "$sum" ] || fail "re-run leaves every file unchanged"
[ "$(sed -n 's/^Sign-in key:  //p' "$WORK/out")" = "$key" ] || fail "re-run prints the same key"
! grep -q 'raw.githubusercontent\|releases/' "$FAKE_LOG" || fail "re-run downloads nothing"
: > "$FAKE_LOG"
run_plain
[ "$rc" = 0 ] && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.conf minio/*)" = "$sum" ] || fail "re-run without options finds the install"
chmod 755 "$D"
run_plain --dir "$D" --release v9.9.9
[ "$rc" = 0 ] && [ "$(stat -c %a "$D")" = 700 ] && grep -q "was mode 755; it is now 700" "$WORK/err" || fail "re-run with --release of the installed release, root made private again"
[ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.conf minio/*)" = "$sum" ] || fail "that re-run changes no file"
ok "re-runs (with --dir, with no options, with --release of the installed release) change nothing; a loosened root is made 0700 again"

# 3. Started install: identical options accepted, other options refused.
run_plain --dir "$D" --release v1.2.3
[ "$rc" = 1 ] && grep -q 'pass --upgrade to upgrade it' "$WORK/err" || fail "--release on a started install refused"
run_plain --dir "$D" --override "$SERVER/docker-compose.link.yml"
[ "$rc" = 1 ] && grep -q 'never changes it' "$WORK/err" || fail "--override on a started install refused"
[ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.conf minio/*)" = "$sum" ] || fail "refusals change nothing"
ok "a started install refuses options that would change or upgrade it"

# 4. Overlays in compose/overlays are always applied.
cp "$SERVER/docker-compose.link.yml" "$D/compose/overlays/docker-compose.link.yml"
: > "$FAKE_LOG"
run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q -- "-f $D/compose/overlays/docker-compose.link.yml up -d" "$FAKE_LOG" || fail "overlay applied on re-run"
ok "a re-run keeps overlays from compose/overlays/ (e.g. Link)"

# 4b. A TCP congestion control the kernel lacks, in the merged configuration
# (`docker compose config`), is refused before anything starts: Docker would
# refuse minio and respproxy. An environment value naming the key is not.
cp "$SERVER/docker-compose.tcp-bbr.yml" "$D/compose/overlays/docker-compose.tcp-bbr.yml"
render='  minio:\n    environment:\n      X: net.ipv4.tcp_congestion_control=nosuchcc\n    sysctls:\n      net.ipv4.tcp_congestion_control: %s\n  respproxy:\n    image: x'
: > "$FAKE_LOG"
FAKE_CONFIG_EXTRA="$(printf "$render" nosuchcc)" run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q "sets TCP congestion control 'nosuchcc', but this kernel has no tcp_nosuchcc module" "$WORK/err" &&
  grep -q 'modinfo tcp_nosuchcc' "$FAKE_LOG" && ! grep -q -- ' up -d' "$FAKE_LOG" || fail "a missing algorithm refused"
: > "$FAKE_LOG"
FAKE_CONFIG_EXTRA="$(printf "$render" bbr-x)" FAKE_MODULES=tcp_bbr run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q "'bbr-x'" "$WORK/err" || fail "bbr-x is not taken for bbr"
: > "$FAKE_LOG"
FAKE_CONFIG_EXTRA="$(printf "$render" bbr)" FAKE_MODULES=tcp_bbr run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q -- "-f $D/compose/overlays/docker-compose.tcp-bbr.yml up -d" "$FAKE_LOG" &&
  ! grep -q 'modinfo tcp_nosuchcc' "$FAKE_LOG" || fail "the BBR overlay applied when tcp_bbr exists; the environment entry ignored"
rm "$D/compose/overlays/docker-compose.tcp-bbr.yml"
ok "a TCP congestion control the kernel lacks is refused; bbr with its module applies; an environment entry is ignored"

# 4c. The parser reads every sysctl form as the real Compose renders it.
if docker compose version >/dev/null 2>&1; then
  eval "$(sed -n '/^tcp_cc_from_config()/,/^}/p' "$SCRIPT")"
  mkdir -p "$WORK/forms"
  form() { printf 'services:\n  a:\n    image: alpine\n%b\n' "$2" > "$WORK/forms/$1.yml"; }
  form map '    sysctls:\n      net.ipv4.tcp_congestion_control: m1'
  form inline '    sysctls: {net.ipv4.tcp_congestion_control: m2}'
  form list '    sysctls: ["net.ipv4.tcp_congestion_control=m3"]'
  form var '    sysctls:\n      net.ipv4.tcp_congestion_control: ${JM_TEST_CC:-m4}'
  form nextline '    sysctls:\n      net.ipv4.tcp_congestion_control:\n        m5'
  form slash '    sysctls:\n      net/ipv4/tcp_congestion_control: m6'
  form env '    environment:\n      X: net.ipv4.tcp_congestion_control=no'
  for f in map:m1 inline:m2 list:m3 var:m4 nextline:m5 slash:m6 env:; do
    got="$(env -u JM_TEST_CC docker compose -f "$WORK/forms/${f%%:*}.yml" config | tcp_cc_from_config)"
    [ "$got" = "${f#*:}" ] || fail "sysctl form ${f%%:*} read as '$got', want '${f#*:}'"
  done
  ok "every sysctl form (map, inline map, list, \${} default, next line, slash key) is read; environment is not"
else
  ok "# SKIP docker compose not installed: sysctl forms not checked against Compose"
fi

# 5. Drift: a service made from other files is never recreated.
FAKE_HAVE_HASH=hash-by-hand run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'running services juicemount-manager do not match' "$WORK/err" && grep -q 'Docker Compose was upgraded' "$WORK/err" &&
  ! grep -q 'cause 2 is likely' "$WORK/err" || fail "drift refused, naming both causes"
FAKE_HAVE_HASH=hash-by-hand FAKE_COMPOSE_VERSION=6.1.0 run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'Docker Compose was 5.0.0 when this install was made and is 6.1.0 now, so cause 2 is likely' "$WORK/err" || fail "drift names a changed compose version"
ok "a re-run refuses when a running service differs from the install's files"
rm "$D/compose/overlays/docker-compose.link.yml"
FAKE_HAVE_HASH_REDIS=hash-by-hand FAKE_HAVE_HASH=hash-by-hand run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'Redis is among them: do not run a bare' "$WORK/err" &&
  grep -q -- "jm-compose up -d --no-deps juicemount-manager'" "$WORK/err" && grep -q 'aof_last_bgrewrite_status:ok' "$WORK/err" &&
  ! grep -q "If the files are as intended, '$D/compose/jm-compose up -d' recreates" "$WORK/err" || fail "drift including Redis names the safe order"
ok "when Redis drifted, the advice is the safe order, never a bare up -d"

# 9b. A started install never starts a Redis that would replay under the
#     0.5.0 ACL; a running one is left alone with a warning.
OLD_ACL='user default off resetpass resetkeys resetchannels -@all'
NEW_ACL='user default off resetpass resetkeys resetchannels ~* &* +@all'
cp "$D/compose/redis.acl" "$WORK/redis.acl.new"
sed -i "s/^user default .*/$OLD_ACL/" "$D/compose/redis.acl"
sum_acl="$(cd "$D/compose" && sha256sum redis.acl .env)"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=false run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'Redis is not running, and .*redis.acl has the 0.5.0 ACL' "$WORK/err" && grep -q 'Copy .*/redis (its appendonlydir)' "$WORK/err" &&
  grep -q 'aof_rewrite_scheduled:0, aof_rewrite_in_progress:0 and aof_last_bgrewrite_status:ok' "$WORK/err" &&
  ! grep -q ' up -d' "$FAKE_LOG" || fail "stopped Redis with the 0.5.0 ACL file is not started"
FAKE_REDIS_RUNNING=false FAKE_NO_REDIS=1 run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'Redis is not running' "$WORK/err" || fail "no Redis container and the 0.5.0 ACL file: refused"
FAKE_REDIS_RUNNING=true run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q 'WARNING: .*redis.acl has the 0.5.0 ACL, and Redis will use it at its next start' "$WORK/err" || fail "running Redis with the 0.5.0 ACL: warning, no refusal"
[ "$(cd "$D/compose" && sha256sum redis.acl .env)" = "$sum_acl" ] || fail "setup never replaces the ACL on a started install"
cp "$WORK/redis.acl.new" "$D/compose/redis.acl"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=false FAKE_RENDERED_ACL="$OLD_ACL" run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'it was last started with the 0.5.0 ACL. That start may already have dropped transactions' "$WORK/err" && ! grep -q ' up -d' "$FAKE_LOG" || fail "stopped Redis last started with the 0.5.0 ACL is not started"
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$OLD_ACL" run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q 'WARNING: Redis is running with the 0.5.0 ACL' "$WORK/err" || fail "Redis running with the 0.5.0 ACL: warning"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=false FAKE_RENDERED_ACL="$NEW_ACL" run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q ' up -d' "$FAKE_LOG" || fail "stopped Redis with the fixed ACL is started"
ok "a stopped Redis under the 0.5.0 ACL (file or last start) is never started; a running one gets a warning; the ACL file is never replaced"

# 5b. Another folder with the same project name: never taken over, either
#     by a fresh install or by a re-run of an install in another folder.
mkdir -p "$WORK/new-empty"
run_plain --yes --dir "$WORK/new-empty"
[ "$rc" = 1 ] && grep -q "Compose project 'juicemount' already runs from $D/compose, not $WORK/new-empty/compose" "$WORK/err" &&
  [ -z "$(ls -A "$WORK/new-empty")" ] || fail "fresh install over a running project of the same name refused"
cp -a "$D" "$WORK/copy"
run_plain --dir "$WORK/copy"
[ "$rc" = 1 ] && grep -q 'already runs from' "$WORK/err" || fail "re-run of another folder's install refused"
rm -rf "$WORK/copy" "$WORK/new-empty"
ok "a project name already running from another folder is never taken over"

# 5c. Not root: a private compose folder is reported as such.
if [ "$(id -u)" != 0 ]; then
  chmod 000 "$D/compose"
  run_plain --dir "$D"
  chmod 700 "$D/compose"
  [ "$rc" = 1 ] && grep -q 'cannot read it (it is private to root): run this command as root' "$WORK/err" || fail "unreadable compose folder: run as root"
  set +e
  PATH="$WORK/bin:$PATH" setsid bash "$SCRIPT" --host nas.example --yes --pool tank > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
  set -e
  [ "$rc" = 1 ] && grep -q 'ZFS datasets needs root' "$WORK/err" || fail "ZFS without root refused"
  ok "without root: an unreadable install folder and ZFS mode say to run as root"
fi

# 5d. Found through the Docker label: checked like --dir; made private only
#     when setup wrote its .env.
if [ "$(id -u)" != 0 ]; then
  chmod 000 "$D"
  run_plain
  chmod 700 "$D"
  [ "$rc" = 1 ] && grep -q 'which this user cannot enter (it is private to root): run this command as root' "$WORK/err" || fail "label folder behind a private root: run as root"
fi
mkdir -p "$WORK/my data/compose"; touch "$WORK/my data/compose/.env"; cp "$FAKE_DIR/running" "$WORK/running.bak"
echo "$WORK/my data/compose" > "$FAKE_DIR/running"
run_plain
[ "$rc" = 1 ] && grep -q 'a path with characters juicemount-setup does not handle' "$WORK/err" || fail "label folder with unsafe characters refused"
cp "$WORK/running.bak" "$FAKE_DIR/running"; rm -rf "$WORK/my data"
cp "$E" "$WORK/env.bak2"; sed -i '/^JM_SETUP_RELEASE=/d' "$E"; chmod 755 "$D"
run_plain --dir "$D"
[ "$rc" = 0 ] && [ "$(stat -c %a "$D")" = 755 ] || fail "a folder whose .env setup did not write is not chmodded (rc=$rc)"
cp "$WORK/env.bak2" "$E"; chmod 700 "$D"
ok "a folder found by its Docker label is checked like --dir, says 'run as root' when private, and is chmodded only when setup wrote its .env"

# 6. A lost secret is refused, never regenerated.
cp "$E" "$WORK/env.bak"
sed -i '/^JM_PROXY_BG_PASSWORD=/d' "$E"
run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'lacks a usable JM_PROXY_BG_PASSWORD' "$WORK/err" && ! grep -q '^JM_PROXY_BG_PASSWORD=' "$E" || fail "missing secret refused, not regenerated"
cp "$WORK/env.bak" "$E"
ok "an install missing a secret is refused, never regenerated"

# 6b. Per-Mac object keys: an install whose .env has no per-Mac lines (made
# before they were the default) stays as it is; a switch that is on without
# its key admin secret is refused.
cp "$E" "$WORK/env.bak"
sed -i '/^JM_OBJ_PER_MAC_SERVER=/d;/^JM_OBJ_PER_MAC=/d;/^COMPOSE_PROFILES=/d;/^JM_OBJ_KEYADMIN_SECRET_KEY=/d;/^# Per-Mac object keys/d' "$E"
old_env="$(sha256sum < "$E")"
run_plain --dir "$D"
[ "$rc" = 0 ] && [ "$(sha256sum < "$E")" = "$old_env" ] || fail "an install without per-Mac or versioning lines is left unchanged (rc=$rc)"
printf 'JM_OBJ_PER_MAC_SERVER=1\n' >> "$E"
run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 'JM_OBJ_PER_MAC_SERVER=1 but lacks a usable JM_OBJ_KEYADMIN_SECRET_KEY' "$WORK/err" &&
  ! grep -q '^JM_OBJ_KEYADMIN_SECRET_KEY=' "$E" || fail "a per-Mac switch without its secret refused, nothing generated"
cp "$WORK/env.bak" "$E"
ok "an existing install keeps its per-Mac choice (none = off); a switch without its secret is refused"

# 7. Data without its .env: refused before anything is written.
reset
mkdir -p "$D/redis"; echo x > "$D/redis/appendonly.aof"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'already holds data' "$WORK/err" && nothing_written "$D/compose" || fail "existing data without .env refused"
reset
mkdir -p "$D/empty-skeleton"; echo notes > "$D/notes.txt"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'already holds files but no JuiceMount settings' "$WORK/err" && nothing_written "$D/compose" || fail "non-empty root folder refused"
rm "$D/notes.txt"
run_plain --dry-run --dir "$D"
[ "$rc" = 0 ] || fail "a root folder with only empty folders is accepted"
ok "existing data, or any file in the root folder, without its secrets is refused before anything is written"

# 8. Release checks: each digest tied to its own key, SHA256SUMS, age.
reset
write_release b a
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'JM_MANAGER_DIGEST in server-images.env is not the digest release-manifest.json gives' "$WORK/err" && nothing_written "$D" || fail "swapped digests refused"
reset
sed -i 's/^JM_FARM_DIGEST=.*/JM_FARM_DIGEST=latest/' "$FAKE_DIR/server-images.env"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'does not match the release.s SHA256SUMS' "$WORK/err" && nothing_written "$D" || fail "file not matching SHA256SUMS refused"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'not KEY=sha256' "$WORK/err" && nothing_written "$D" || fail "malformed digest refused"
reset
run_plain --yes --dir "$D" --release v9.9.8
[ "$rc" = 1 ] && grep -q 'release v9.9.8 has a release-manifest.json for version 9.9.9' "$WORK/err" && nothing_written "$D" || fail "manifest version must match --release"
FAKE_OLD_RELEASE=1 run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'predates juicemount-setup' "$WORK/err" && nothing_written "$D" || fail "old release refused"
ok "swapped digests, a file not in SHA256SUMS, a malformed digest, a version other than --release and a pre-setup release are refused"

# 8b. A release (or source) whose redis.acl has the 0.5.0 line is refused
#     before anything is written.
reset
cp -a "$SERVER" "$WORK/oldsrc"
sed -i "s/^user default .*/user default off resetpass resetkeys resetchannels -@all/" "$WORK/oldsrc/redis.acl"
run_plain --yes --dir "$D" --source "$WORK/oldsrc"
[ "$rc" = 1 ] && grep -q 'has the 0.5.0 default user line' "$WORK/err" && nothing_written "$D" || fail "0.5.0 redis.acl refused before writing"
run_plain --dry-run --dir "$D" --source "$WORK/oldsrc"
[ "$rc" = 1 ] && grep -q 'has the 0.5.0 default user line' "$WORK/err" || fail "dry run refuses the 0.5.0 redis.acl"
rm -rf "$WORK/oldsrc"
ok "a redis.acl with the 0.5.0 default line is refused before any write, also in a dry run"

# 8c. Under a setgid parent the root still ends up private.
reset
mkdir -p "$WORK/sgid"; chmod g+s "$WORK/sgid"
run_plain --yes --dir "$WORK/sgid/data"
[ "$rc" = 0 ] && [ "$(stat -c %a "$WORK/sgid/data")" = 700 ] || fail "install under a setgid parent (rc=$rc, mode $(stat -c %a "$WORK/sgid/data" 2>/dev/null))"
rm -f "$FAKE_DIR/running"; rm -rf "$WORK/sgid"
ok "under a setgid parent the root is created 0700 (setgid cleared)"

# 9. Without a terminal, --yes is required.
reset
run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q 're-run with --yes' "$WORK/err" && nothing_written "$D" || fail "no terminal without --yes refused"
ok "without a terminal and --yes it stops before changing anything"

# 10. Every check runs before the first write, also in a dry run.
reset
run_plain --dry-run --dir "$D"
[ "$rc" = 0 ] && grep -q 'every check passed; nothing was changed' "$WORK/err" && nothing_written "$D" || fail "dry run writes nothing"
reset
FAKE_OTHER='ix-juicemount|ghcr.io/lelanddutcher/juicemount-manager@sha256:x|/ix-juicemount-juicemount-manager-1' run_plain --dry-run --dir "$D"
[ "$rc" = 1 ] && grep -q 'another JuiceMount is on this host' "$WORK/err" && nothing_written "$D" || fail "dry run refuses another JuiceMount"
FAKE_OTHER='|ghcr.io/lelanddutcher/jm-respproxy@sha256:x|/loose-proxy' run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'container /loose-proxy' "$WORK/err" && nothing_written "$D" || fail "loose JuiceMount container refused"
if command -v python3 >/dev/null 2>&1; then
  python3 -c 'import socket,sys,time
s=socket.socket(); s.bind(("127.0.0.1",0)); s.listen(); print(s.getsockname()[1], flush=True); time.sleep(120)' > "$WORK/port" &
  LISTENER=$!
  for _ in 1 2 3 4 5 6 7 8 9 10; do [ -s "$WORK/port" ] && break; sleep 0.2; done
  FAKE_PORT="$(cat "$WORK/port")" run_plain --dry-run --dir "$D"
  [ "$rc" = 1 ] && grep -q "port $(cat "$WORK/port")/tcp is already in use" "$WORK/err" || fail "dry run refuses a port in use"
  FAKE_PORT="$(cat "$WORK/port")" run_plain --yes --dir "$D"
  [ "$rc" = 1 ] && nothing_written "$D" || fail "port in use: nothing written"
  kill "$LISTENER"; LISTENER=""
  if command -v ss >/dev/null 2>&1; then
    python3 -c 'import socket,time
s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("0.0.0.0",0)); print(s.getsockname()[1], flush=True); time.sleep(120)' > "$WORK/uport" &
    LISTENER=$!
    for _ in 1 2 3 4 5 6 7 8 9 10; do [ -s "$WORK/uport" ] && break; sleep 0.2; done
    FAKE_PORT="$(cat "$WORK/uport")" FAKE_PORT_PROTO=udp run_plain --dry-run --dir "$D"
    [ "$rc" = 1 ] && grep -q "port $(cat "$WORK/uport")/udp is already in use" "$WORK/err" || fail "a UDP port in use on any address is refused"
    kill "$LISTENER"; LISTENER=""
  fi
fi
ok "another JuiceMount (ix-juicemount, loose containers) and a port in use are refused before any write, also in a dry run"

# 11. TrueNAS: datasets on the pool with most free space, never boot-pool.
reset
run --yes
[ "$rc" = 0 ] || fail "TrueNAS install exits 0 (rc=$rc)"
grep -qx 'zfs create -p .* big/juicemount' "$FAKE_LOG" && grep -qx 'zfs create -p .* big/juicemount/bucket' "$FAKE_LOG" &&
  grep -qx 'zfs create -p .* big/juicemount/compose' "$FAKE_LOG" || fail "datasets created on pool big"
! grep -q 'boot-pool/' "$FAKE_LOG" || fail "boot-pool untouched"
TE="$FAKE_DIR/mnt/big/juicemount/compose/.env"
[ "$(envval "$TE" JM_FARM_STORAGE_CAPACITY_BYTES)" = 7000000000000 ] || fail "capacity from zpool size"
: > "$FAKE_LOG"; rm -f "$FAKE_DIR/running"
run --pool tank --yes
[ "$rc" = 0 ] && grep -qx 'zfs create -p .* tank/juicemount' "$FAKE_LOG" || fail "--pool selects the pool"
grep -qx 'zfs create -p -o acltype=posixacl -o aclmode=discard tank/juicemount' "$FAKE_LOG" || fail "datasets created with POSIX ACLs and aclmode=discard"
[ "$(stat -c %a "$FAKE_DIR/mnt/tank/juicemount")" = 700 ] || fail "setgid dataset root made 0700"
reset
FAKE_NO_ACLMODE=1 run --pool tank --yes
[ "$rc" = 0 ] && grep -qx 'zfs create -p -o acltype=posixacl tank/juicemount' "$FAKE_LOG" || fail "without the aclmode property only acltype is set"
reset
printf 'tank/juicemount\n' > "$FAKE_DIR/datasets"; mkdir -p "$FAKE_DIR/mnt/tank/juicemount"
FAKE_NFSV4=tank/juicemount run --pool tank --yes
[ "$rc" = 1 ] && grep -q 'dataset tank/juicemount uses NFSv4 ACLs' "$WORK/err" && ! grep -q 'zfs create' "$FAKE_LOG" || fail "NFSv4 ACL dataset refused"
ok "TrueNAS: datasets on the pool with most free space (or --pool), POSIX ACLs and aclmode=discard, 0700 root; an NFSv4-ACL dataset is refused; capacity from zpool"

# 12. A non-empty root folder that the new dataset would hide.
reset
mkdir -p "$FAKE_DIR/mnt/tank/juicemount"; echo notes > "$FAKE_DIR/mnt/tank/juicemount/notes.txt"
run --pool tank --yes
[ "$rc" = 1 ] && grep -q 'juicemount is a folder with content, not a dataset; a new dataset tank/juicemount would hide it' "$WORK/err" &&
  ! grep -q 'zfs create' "$FAKE_LOG" || fail "non-empty root folder refused"
run --pool tank --dry-run
[ "$rc" = 1 ] && grep -q 'would hide it' "$WORK/err" || fail "dry run refuses the non-empty root folder"
ok "a non-empty root folder that a new dataset would hide is refused (also in a dry run)"

# 13. Unmounted or locked datasets look empty: refused.
reset
printf 'tank/juicemount\n' > "$FAKE_DIR/datasets"; mkdir -p "$FAKE_DIR/mnt/tank/juicemount"
FAKE_UNMOUNTED=tank/juicemount run --pool tank --yes
[ "$rc" = 1 ] && grep -q 'dataset tank/juicemount is not mounted' "$WORK/err" && ! grep -q 'zfs create' "$FAKE_LOG" || fail "unmounted dataset refused"
printf 'tank/juicemount/redis\n' >> "$FAKE_DIR/datasets"
FAKE_LOCKED=tank/juicemount/redis run --pool tank --yes
[ "$rc" = 1 ] && grep -q 'dataset tank/juicemount/redis is locked' "$WORK/err" || fail "locked child dataset refused"
reset
printf 'tank/juicemount\n' > "$FAKE_DIR/datasets"
FAKE_LOCKED=tank/juicemount run --yes
[ "$rc" = 1 ] && grep -q 'tank/juicemount exists but is locked or not mounted' "$WORK/err" && ! grep -q 'zfs create' "$FAKE_LOG" || fail "locked install on another pool stops the scan"
printf 'tank/juicemount/redis\n' >> "$FAKE_DIR/datasets"; mkdir -p "$FAKE_DIR/mnt/tank/juicemount/redis"
FAKE_LOCKED=tank/juicemount/redis run --yes
[ "$rc" = 1 ] && grep -q 'tank/juicemount/redis exists but is locked or not mounted' "$WORK/err" || fail "locked child dataset stops the scan"
reset
FAKE_LOCKED=tank run --pool tank --yes
[ "$rc" = 1 ] && grep -q 'pool tank is locked' "$WORK/err" || fail "locked pool refused"
ok "an unmounted or locked dataset or pool is refused, not taken for empty"

# 14. Failures name their cause and keep the settings.
reset
FAKE_FAIL=pull run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'could not download an image' "$WORK/err" && [ -f "$D/compose/.env" ] || fail "pull failure explained"
key1="$(envval "$D/compose/.env" JM_ADMIN_KEY)"
FAKE_FAIL=up FAKE_INIT_EXIT=4 run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'juicefs-init exit 4' "$WORK/err" && [ "$(envval "$D/compose/.env" JM_ADMIN_KEY)" = "$key1" ] || fail "juicefs-init exit code named, settings kept"
ok "an image that cannot be pulled, or a failed juicefs-init, stops with the cause and keeps the settings"

# 15. An install that never started takes a newer release and an override,
#     keeping every secret byte for byte.
rm -f "$FAKE_DIR/running"
secrets_before="$(secrets_of "$D/compose/.env")"
sed -i '/^JM_SETUP_COMPOSE_VERSION=/d' "$D/compose/.env"
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
printf 'services:\n  minio:\n    image: example.invalid/store@sha256:%s\n' "$(hex64 f)" > "$WORK/override.yml"
: > "$FAKE_LOG"
run_plain --yes --dir "$D" --release v9.9.10 --override "$WORK/override.yml"
[ "$rc" = 0 ] || fail "never-started install re-run exits 0 (rc=$rc)"
[ "$(secrets_of "$D/compose/.env")" = "$secrets_before" ] || fail "secrets unchanged"
[ "$(envval "$D/compose/.env" JM_MANAGER_DIGEST)" = "sha256:$(hex64 e)" ] && [ "$(envval "$D/compose/.env" JM_SETUP_RELEASE)" = 9.9.10 ] || fail "--release applied"
grep -q 'releases/download/v9.9.10/' "$FAKE_LOG" || fail "the requested release was read"
cmp -s "$WORK/override.yml" "$D/compose/docker-compose.override.yml" && grep -q -- "-f $D/compose/docker-compose.override.yml" "$FAKE_LOG" || fail "override installed and used"
[ "$(stat -c %a "$D/compose/.env")" = 600 ] || fail ".env stays 0600"
[ "$(envval "$D/compose/.env" JM_SETUP_COMPOSE_VERSION)" = 5.0.0 ] || fail "a missing JM_SETUP_COMPOSE_VERSION is added"
ok "a never-started install takes --release and --override; every secret stays byte for byte"

# 16. A Manager that refuses the key is reported.
FAKE_HTTP=401 run_plain --dir "$D"
[ "$rc" = 1 ] && grep -q "refuses this install's key" "$WORK/err" || fail "401 reported"
ok "a Manager that refuses the key is reported"

# 17. A project of the same name not made by setup is left alone.
reset
mkdir -p "$WORK/other"; echo "$WORK/other" > "$FAKE_DIR/running"
run_plain --yes
[ "$rc" = 1 ] && grep -q 'was not made by juicemount-setup' "$WORK/err" || fail "foreign project refused"
ok "a Compose project of the same name made by hand is refused"

# 18. Paths: .. is resolved; / and system folders are refused.
reset
for bad in /srv/.. /tmp/a/../.. /etc/juicemount /mnt/tank /usr; do
  run_plain --yes --dir "$bad"
  [ "$rc" = 1 ] && grep -q 'system folder\|root of a pool' "$WORK/err" || fail "--dir $bad refused"
done
run_plain --yes --images-env "$FAKE_DIR/server-images.env" --dir "$D"
[ "$rc" = 1 ] && grep -q -- '--images-env needs --source' "$WORK/err" || fail "--images-env alone refused"
nothing_written "$D" || fail "path refusals write nothing"
ok "--dir resolves .. and refuses / and system folders; --images-env needs --source"

# 19. A failed random read never writes an empty secret.
reset
mkdir -p "$WORK/bin-od"; printf '#!/bin/sh\nexit 1\n' > "$WORK/bin-od/od"; chmod +x "$WORK/bin-od/od"
save_fakes
set +e
PATH="$WORK/bin-od:$PLAIN:$PATH" setsid bash "$SCRIPT" --host nas.example --yes --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null
rc=$?
set -e
[ "$rc" = 1 ] && grep -q 'could not read random bytes' "$WORK/err" && [ ! -e "$D/compose/.env" ] || fail "random failure writes no .env"
ok "a failed random read stops before .env is written"

# 20. Piped: --help prints the options; a download cut short runs nothing.
set +e
bash -s -- --help < "$SCRIPT" > /dev/null 2> "$WORK/err"; rc=$?
set -e
[ "$rc" = 2 ] && grep -q -- '--dry-run' "$WORK/err" || fail "piped --help prints the options"
save_fakes
for cut in 2 4 8; do
  : > "$FAKE_LOG"
  set +e
  head -c "-$cut" "$SCRIPT" | PATH="$PLAIN:$PATH" bash -s -- --yes --dir "$D" > /dev/null 2> "$WORK/err"; rc=$?
  set -e
  [ "$rc" != 0 ] && [ ! -s "$FAKE_LOG" ] || fail "a download cut by $cut bytes runs nothing"
done
ok "piped --help prints the options; a truncated download runs nothing"

# 21. --upgrade refuses missing/fresh install and missing lib/atomic_file.sh.
reset
: > "$FAKE_LOG"
run_plain --upgrade --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'no existing install' "$WORK/err" && nothing_written "$D" || fail "--upgrade on empty dir refused"
mkdir -p "$D/compose"; touch "$D/compose/.env"
run_plain --upgrade --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'no existing install' "$WORK/err" && [ ! -e "$D/compose/docker-compose.yml" ] || fail "--upgrade without docker-compose.yml refused"
mkdir -p "$WORK/standalone"
cp "$SCRIPT" "$WORK/standalone/juicemount-setup.sh"
set +e
PATH="$PLAIN:$PATH" setsid bash "$WORK/standalone/juicemount-setup.sh" --host nas.example --upgrade --yes --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null
rc=$?
set -e
[ "$rc" = 1 ] && grep -q 'requires lib/atomic_file.sh' "$WORK/err" || fail "--upgrade without lib/atomic_file.sh fails closed"
rm -rf "$WORK/standalone"
ok "--upgrade refuses fresh/incomplete install and missing lib/atomic_file.sh"

# Helper: establish a valid installed stack on release 9.9.9 in $D.
setup_v999() {
  reset
  mkdir -p "$WORK/src-import"
  run_plain --yes --dir "$D" --import "$WORK/src-import"
  [ "$rc" = 0 ] || fail "setup_v999 failed (rc=$rc)"
  printf 'TZ=America/Chicago\n' >> "$D/compose/.env"
  chmod 0600 "$D/compose/.env"
}

# 22. --upgrade refuses 0.5.0 Redis ACL (running, stopped, and on-disk); plain re-run still warns.
setup_v999
OLD_ACL='user default off resetpass resetkeys resetchannels -@all'
NEW_ACL='user default off resetpass resetkeys resetchannels ~* &* +@all'
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
pre_sum="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$OLD_ACL" run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && grep -q 'refusing --upgrade' "$WORK/err" && grep -q 'BGREWRITEAOF' "$WORK/err" &&
  ! grep -q ' up -d' "$FAKE_LOG" && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum" ] || fail "--upgrade with running 0.5.0 Redis ACL refused"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=false FAKE_RENDERED_ACL="$OLD_ACL" run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && ! grep -q ' up -d' "$FAKE_LOG" && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum" ] || fail "--upgrade with stopped 0.5.0 Redis ACL refused"
# Plain re-run when running Redis has 0.5.0 ACL still warns and exits 0.
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$OLD_ACL" run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q 'WARNING: Redis is running with the 0.5.0 ACL' "$WORK/err" || fail "plain re-run with running 0.5.0 ACL still warns and exits 0"
# On-disk redis.acl with 0.5.0 ACL while running Redis has fixed ACL.
cp "$D/compose/redis.acl" "$WORK/acl.good"
sed -i "s/^user default .*/$OLD_ACL/" "$D/compose/redis.acl"
disk_acl_sum="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$NEW_ACL" run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && grep -q 'refusing --upgrade' "$WORK/err" && ! grep -q ' up -d' "$FAKE_LOG" &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$disk_acl_sum" ] || fail "--upgrade with on-disk 0.5.0 redis.acl refused"
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$NEW_ACL" run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q 'WARNING: .*redis.acl has the 0.5.0 ACL' "$WORK/err" || fail "plain re-run with on-disk 0.5.0 ACL still warns and exits 0"
cp "$WORK/acl.good" "$D/compose/redis.acl"
ok "--upgrade refuses 0.5.0 Redis ACL (running, stopped, and on-disk) before mutation; plain re-run still warns"

# 23. Happy-path --upgrade (plus --dry-run) updates atomically and preserves secrets, redis.acl, COMPOSE_PROFILES, TZ, and imports.
setup_v999
key_before="$(envval "$D/compose/.env" JM_ADMIN_KEY)"
secrets_before="$(secrets_of "$D/compose/.env")"
printf '# custom-acl-marker\n' >> "$D/compose/redis.acl"
acl_sum_before="$(sha256sum < "$D/compose/redis.acl")"
cp "$SERVER/docker-compose.link.yml" "$D/compose/overlays/docker-compose.link.yml"
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
pre_all_sum="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
run_plain --upgrade --dry-run --dir "$D" --release v9.9.10
[ "$rc" = 0 ] && grep -q 'Dry run: every check passed; nothing was changed' "$WORK/err" &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_all_sum" ] &&
  ! grep -q ' up -d' "$FAKE_LOG" || fail "--upgrade --dry-run writes nothing"
: > "$FAKE_LOG"
FAKE_COMMIT_NEW=2222222222222222222222222222222222222222
FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$NEW_ACL" run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 0 ] || fail "happy-path --upgrade exits 0 (rc=$rc)"
[ "$(wc -l < "$WORK/out")" = 2 ] && [ "$(sed -n 's/^Sign-in key:  //p' "$WORK/out")" = "$key_before" ] || fail "upgrade prints Manager URL and preserved key"
[ "$(envval "$D/compose/.env" JM_SETUP_RELEASE)" = 9.9.10 ] &&
  [ "$(envval "$D/compose/.env" JM_MANAGER_DIGEST)" = "sha256:$(hex64 e)" ] || fail ".env release & digest updated"
[ "$(secrets_of "$D/compose/.env")" = "$secrets_before" ] || fail "secrets preserved byte-for-byte"
[ "$(envval "$D/compose/.env" COMPOSE_PROFILES)" = per-mac ] && [ "$(envval "$D/compose/.env" TZ)" = "America/Chicago" ] || fail "COMPOSE_PROFILES and TZ preserved"
[ "$(stat -c %a "$D/compose/.env")" = 600 ] || fail ".env stays 0600"
[ "$(sha256sum < "$D/compose/redis.acl")" = "$acl_sum_before" ] || fail "redis.acl never overwritten"
grep -q -- "$WORK/src-import:/sources/src-import:ro" "$D/compose/docker-compose.yml" || fail "existing --import mount preserved"
grep -q -- "-f $D/compose/overlays/docker-compose.link.yml up -d" "$FAKE_LOG" || fail "overlay applied during upgrade"
order() { grep -oE ' (stop [a-z -]*|up -d)$' "$FAKE_LOG" | tr -d '\n'; }
[ "$(order)" = " stop juicefs juicefarm juicemount-manager stop respproxy up -d" ] || fail "the mounts, then the proxy stop before the upgrade replaces Redis: $(order)"
ok "happy-path --upgrade updates atomically, preserves secrets, redis.acl, COMPOSE_PROFILES, TZ, and imports"

# 23b. Bucket versions on --upgrade: turned on where .env says nothing and the
#      disk has room, with the cost in the plan; an explicit choice stays.
fake_df() { export FAKE_DF="1000000000 $1 $2"; }
upgrade_versions() { # .env line or "" -> runs the upgrade
  setup_v999
  sed -i '/^JM_OBJ_VERSIONING=/d' "$D/compose/.env"
  [ -z "$1" ] || printf '%s\n' "$1" >> "$D/compose/.env"
  write_release e b 9.9.10
  sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
  (cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
  shift
  FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$NEW_ACL" run_plain --upgrade --yes --dir "$D" --release v9.9.10 "$@"
  [ "$rc" = 0 ] || fail "upgrade with a versioning choice (rc=$rc)"
}
fake_df 500000000 500000000
upgrade_versions ""
[ "$(grep -c '^JM_OBJ_VERSIONING=on$' "$D/compose/.env")" = 1 ] && grep -q 'Versions:  turned on now' "$WORK/err" &&
  grep -q 'as much as is deleted in 8 days' "$WORK/err" && grep -q 'Free now: 476 GB (50 %)' "$WORK/err" || fail "--upgrade turns bucket versions on and says what they cost"
upgrade_versions "JM_OBJ_VERSIONING="
[ "$(grep -c '^JM_OBJ_VERSIONING=on$' "$D/compose/.env")" = 1 ] || fail "an empty value counts as no choice"
upgrade_versions "" --dry-run
! grep -q '^JM_OBJ_VERSIONING=' "$D/compose/.env" && grep -q 'Versions:  turned on now' "$WORK/err" || fail "--dry-run shows the plan and writes nothing"
upgrade_versions "JM_OBJ_VERSIONING=off"
[ "$(envval "$D/compose/.env" JM_OBJ_VERSIONING)" = off ] && grep -q 'Versions:  off (kept as it is)' "$WORK/err" || fail "an explicit off stays off"
FAKE_BUCKET=Enabled upgrade_versions "JM_OBJ_VERSIONING=on"
[ "$(envval "$D/compose/.env" JM_OBJ_VERSIONING)" = on ] && grep -q 'Versions:  on (kept as it is)' "$WORK/err" || fail "on stays on"
upgrade_versions "JM_OBJ_VERSIONING=on"
grep -q 'Versions:  on in .env (kept as it is; the storage did not answer' "$WORK/err" || fail "on in .env and no answer from the storage is said"
FAKE_BUCKET=Suspended FAKE_TRASH="$((70 << 30)) 7" upgrade_versions "JM_OBJ_VERSIONING=on"
grep -q '.env says on, but the storage does not keep versions yet' "$WORK/err" && grep -q 'the old versions take about 80 GB' "$WORK/err" &&
  grep -q 'set JM_OBJ_VERSIONING=off in' "$WORK/err" || fail "on in .env with a bucket that keeps none shows the cost"
FAKE_TRASH="$((70 << 30)) 7" upgrade_versions ""
grep -q 'In the trash now: 70 GB, deleted in the last 7 days' "$WORK/err" && grep -q 'the old versions take about 80 GB' "$WORK/err" &&
  grep -q 'add JM_OBJ_VERSIONING=off to' "$WORK/err" && grep -q '^JM_OBJ_VERSIONING=on$' "$D/compose/.env" || fail "the plan says how much space the old versions will take"
FAKE_TRASH="$((350 << 30)) 7" upgrade_versions ""
! grep -q '^JM_OBJ_VERSIONING=' "$D/compose/.env" && grep -q 'stay off: only 50 % of the disk is free (476 GB), and the old versions would take about 400 GB of it' "$WORK/err" || fail "versions stay off where the usual deletions would fill the disk"
fake_df 900000000 100000000
upgrade_versions ""
! grep -q '^JM_OBJ_VERSIONING=' "$D/compose/.env" && grep -q 'stay off: only 10 % of the disk is free (95 GB)' "$WORK/err" || fail "a nearly full disk keeps versions off"
unset FAKE_DF
ok "--upgrade turns bucket versions on with the cost in the plan; an explicit choice or a nearly full disk keeps them off"

# 24. Auto-rollback on up -d failure and health-check failure when jm-compose EXISTED pre-upgrade.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
printf '# pre-upgrade-compose-marker\n' >> "$D/compose/docker-compose.yml"
printf '# pre-upgrade-wrapper-marker\n' >> "$D/compose/jm-compose"
pre_sum="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_FAIL=up-once run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] && grep -q 'rolled back to pre-upgrade configuration' "$WORK/err" || fail "auto-rollback on up -d failure"
stops=" stop juicefs juicefarm juicemount-manager stop respproxy up -d"
[ "$(order)" = "$stops$stops" ] || fail "the rollback stops them before Redis too: $(order)"
: > "$FAKE_LOG"
FAKE_HTTP=503 JM_SETUP_WAIT_SECONDS=0 run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] && grep -q 'Manager health check failed after upgrade' "$WORK/err" || fail "auto-rollback on health-check failure"
# When rollback up -d itself fails, snapshot dir is preserved and printed.
: > "$FAKE_LOG"
FAKE_FAIL=up run_plain --upgrade --yes --dir "$D" --release v9.9.10
snap_kept="$(sed -n 's/.*pre-upgrade snapshot preserved at: //p' "$WORK/err" | tail -n 1)"
[ "$rc" = 1 ] && [ -n "$snap_kept" ] && [ -d "$snap_kept" ] &&
  [[ "$snap_kept" == "$D/compose/.upgrade-snap."* ]] &&
  [ "$(stat -c %a "$snap_kept")" = 700 ] &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum" ] || fail "failed rollback leaves 0700 snapshot dir in compose/ and prints path"
rm -rf "$snap_kept"
ok "auto-rollback on up -d and health-check failure restores exact pre-upgrade files (and preserves snapshot if rollback fails)"

# 25. Auto-rollback when jm-compose was ABSENT pre-upgrade: rollback up -d succeeds without jm-compose, then removes newly created jm-compose.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
rm -f "$D/compose/jm-compose"
printf '# pre-upgrade-absent-wrapper-marker\n' >> "$D/compose/docker-compose.yml"
pre_sum_nowrp="$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)"
: > "$FAKE_LOG"
FAKE_HTTP=503 JM_SETUP_WAIT_SECONDS=0 run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ ! -e "$D/compose/jm-compose" ] &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)" = "$pre_sum_nowrp" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] && grep -q 'rolled back to pre-upgrade configuration' "$WORK/err" || fail "auto-rollback with absent jm-compose (health failure)"
: > "$FAKE_LOG"
FAKE_FAIL=up-once run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ ! -e "$D/compose/jm-compose" ] &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)" = "$pre_sum_nowrp" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] || fail "auto-rollback with absent jm-compose (up failure)"
ok "auto-rollback when jm-compose was absent pre-upgrade restores files, runs rollback up -d, and removes newly created jm-compose"

# 26. Failed .env update (shadowed key, symlink .env) triggers fail-closed rollback even under `if !`.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
rm -f "$D/compose/jm-compose"
printf 'export JM_MANAGER_DIGEST=sha256:%s\n' "$(hex64 a)" >> "$D/compose/.env"
printf '# pre-shadow-marker\n' >> "$D/compose/docker-compose.yml"
pre_sum_shadow="$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)"
save_fakes
: > "$FAKE_LOG"
if ! (
  PATH="$PLAIN:$PATH"
  if ! bash "$SCRIPT" --host nas.example --upgrade --yes --dir "$D" --release v9.9.10 > "$WORK/out" 2> "$WORK/err" < /dev/null; then
    exit 1
  fi
  exit 0
); then
  :
else
  fail "shadowed .env passed under if !"
fi
[ ! -e "$D/compose/jm-compose" ] &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)" = "$pre_sum_shadow" ] &&
  ! grep -q ' up -d$' "$FAKE_LOG" &&
  grep -q 'rolled back to pre-upgrade configuration' "$WORK/err" || fail "shadowed .env rollback failed (and must not run up -d)"
# Also test upgrade_install directly inside `if !` (where bash disables set -e inside the callee).
set +e
: > "$FAKE_LOG"
(
  set -euo pipefail
  export PATH="$PLAIN:$PATH"
  eval "$(sed '$d' "$SCRIPT")"
  UPGRADE=1 YES=1 DIR="$D" RELEASE=v9.9.10 HOST=nas.example
  locate_install; CDIR="$ROOT/compose"; STAGE="$(mktemp -d)"
  trap cleanup EXIT
  if ! upgrade_install > "$WORK/out" 2> "$WORK/err"; then
    exit 42
  fi
  exit 0
)
rc=$?
set -e
[ "$rc" = 42 ] && [ ! -e "$D/compose/jm-compose" ] && ! grep -q ' up -d$' "$FAKE_LOG" &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml redis.acl)" = "$pre_sum_shadow" ] || fail "direct if ! upgrade_install failed to roll back cleanly (rc=$rc)"
# Symlink .env must fail closed before mutating anything.
setup_v999
mv "$D/compose/.env" "$WORK/real.env"
ln -s "$WORK/real.env" "$D/compose/.env"
pre_yml_sum="$(sha256sum < "$D/compose/docker-compose.yml")"
run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ -L "$D/compose/.env" ] && [ "$(sha256sum < "$D/compose/docker-compose.yml")" = "$pre_yml_sum" ] || fail "symlink .env refused before mutation"
ok "failed .env update (shadowed key, symlink) triggers fail-closed rollback (without up -d) even under if !"

# 27. [H1] Crashing Manager (`docker compose port` exits 1) triggers rollback instead of aborting under pipefail.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
printf '# pre-portfail-marker\n' >> "$D/compose/docker-compose.yml"
pre_sum_port="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_PORT_FAIL=1 FAKE_HTTP=503 JM_SETUP_WAIT_SECONDS=0 run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum_port" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] && grep -q 'rolled back to pre-upgrade configuration' "$WORK/err" || fail "port exit 1 triggered rollback"
ok "crashing Manager (docker compose port exit 1) triggers rollback cleanly"

# 28. [H2] Newly created --override is removed BEFORE rollback up -d runs.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
printf 'services:\n  minio:\n    image: example.invalid/store@sha256:%s\n' "$(hex64 f)" > "$WORK/new-override.yml"
pre_sum_ov="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_HTTP=503 JM_SETUP_WAIT_SECONDS=0 run_plain --upgrade --yes --dir "$D" --release v9.9.10 --override "$WORK/new-override.yml"
last_up="$(grep -- ' up -d$' "$FAKE_LOG" | tail -n 1)"
[ "$rc" = 1 ] && [ ! -e "$D/compose/docker-compose.override.yml" ] &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum_ov" ] &&
  [ "$(grep -c -- ' up -d$' "$FAKE_LOG")" = 2 ] &&
  [[ "$last_up" != *"docker-compose.override.yml"* ]] || fail "rollback up -d ran with new override or left override behind: $last_up"
ok "rollback removes newly created docker-compose.override.yml before running rollback up -d"

# 29. [M1] Pull failure stops before mutating any file and never runs up -d; INT/TERM trap rolls back.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
pre_sum_pull="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)"
: > "$FAKE_LOG"
FAKE_FAIL=pull run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 1 ] && [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose redis.acl)" = "$pre_sum_pull" ] &&
  ! grep -q ' up -d$' "$FAKE_LOG" && [ -z "$(ls -A "$D/compose" | grep '^\.upgrade-snap\.')" ] || fail "pull failure mutated files or ran up -d"
ok "pull failure during --upgrade stops before any file mutation or up -d"

# 30. [M2] Lazy, permission-checked sourcing of lib/atomic_file.sh.
mkdir -p "$WORK/planted/lib"
cp "$SCRIPT" "$WORK/planted/juicemount-setup.sh"
printf 'touch "%s/lib_executed"\n' "$WORK" > "$WORK/planted/lib/atomic_file.sh"
chmod 0644 "$WORK/planted/lib/atomic_file.sh"
set +e
bash "$WORK/planted/juicemount-setup.sh" --help > "$WORK/out" 2> "$WORK/err"; rc=$?
set -e
[ "$rc" = 2 ] && [ ! -e "$WORK/lib_executed" ] || fail "--help executed lib/atomic_file.sh"
setup_v999
set +e
PATH="$PLAIN:$PATH" setsid bash "$WORK/planted/juicemount-setup.sh" --host nas.example --dry-run --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
set -e
[ "$rc" = 0 ] && [ ! -e "$WORK/lib_executed" ] || fail "plain --dry-run executed lib/atomic_file.sh"
# Group-writable / world-writable / symlink lib/atomic_file.sh refused on --upgrade.
cp "$HERE/lib/atomic_file.sh" "$WORK/planted/lib/atomic_file.sh"
chmod 0664 "$WORK/planted/lib/atomic_file.sh"
set +e
PATH="$PLAIN:$PATH" setsid bash "$WORK/planted/juicemount-setup.sh" --host nas.example --upgrade --yes --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
set -e
[ "$rc" = 1 ] && grep -q 'group/world-writable' "$WORK/err" || fail "--upgrade accepted group-writable atomic_file.sh"
chmod 0644 "$WORK/planted/lib/atomic_file.sh"
chmod 0777 "$WORK/planted/lib"
set +e
PATH="$PLAIN:$PATH" setsid bash "$WORK/planted/juicemount-setup.sh" --host nas.example --upgrade --yes --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
set -e
[ "$rc" = 1 ] && grep -q 'group/world-writable' "$WORK/err" || fail "--upgrade accepted world-writable lib/"
chmod 0755 "$WORK/planted/lib"
ln -sf "$HERE/lib/atomic_file.sh" "$WORK/planted/lib/atomic_file.sh"
set +e
PATH="$PLAIN:$PATH" setsid bash "$WORK/planted/juicemount-setup.sh" --host nas.example --upgrade --yes --dir "$D" > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
set -e
[ "$rc" = 1 ] && grep -q 'missing or unsafe file' "$WORK/err" || fail "--upgrade accepted symlinked atomic_file.sh"
rm -rf "$WORK/planted"
ok "lib/atomic_file.sh is never sourced on --help/plain runs, and --upgrade refuses group/world-writable or symlinked lib"

# 31. [M4] Downgrade refused by default unless --allow-downgrade is passed.
setup_v999
write_release e b 9.9.10
sed -i "s/sha256:$(hex64 a)/sha256:$(hex64 e)/" "$FAKE_DIR/release-manifest.json"
(cd "$FAKE_DIR" && sha256sum release-manifest.json server-images.env > SHA256SUMS)
run_plain --upgrade --yes --dir "$D" --release v9.9.10
[ "$rc" = 0 ] || fail "upgrade to 9.9.10 failed"
write_release a b 9.9.9
pre_sum_dg="$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose)"
: > "$FAKE_LOG"
run_plain --upgrade --yes --dir "$D" --release v9.9.9
[ "$rc" = 1 ] && grep -q 'refusing downgrade from 9.9.10 to 9.9.9' "$WORK/err" &&
  [ "$(cd "$D/compose" && sha256sum .env docker-compose.yml jm-compose)" = "$pre_sum_dg" ] &&
  ! grep -q ' up -d$' "$FAKE_LOG" || fail "downgrade was not refused"
run_plain --upgrade --allow-downgrade --yes --dir "$D" --release v9.9.9
[ "$rc" = 0 ] && [ "$(envval "$D/compose/.env" JM_SETUP_RELEASE)" = 9.9.9 ] || fail "--allow-downgrade failed"
ok "version downgrades are refused unless --allow-downgrade is passed"

# 32. [D-H4] A RAM disk is refused before anything is downloaded or written:
#     tmpfs, ramfs, QNAP's /dev/ramN system folders, zram, an overlay whose
#     changes live on tmpfs. JM_SETUP_ALLOW_SMALL_DISK does not let one past.
WREAL="$(cd -P "$WORK" && pwd -P)"
mounts() { printf '/dev/sda1 / ext4 rw 0 0\n%s\n' "$@" > "$WORK/proc/mounts"; }
for m in "tmpfs $WREAL tmpfs rw 0 0:tmpfs" "none $WREAL ramfs rw 0 0:ramfs" "/dev/ram0 $WREAL ext2 rw 0 0:/dev/ram0 (ext2)" "/dev/ram $WREAL ext2 rw 0 0:/dev/ram (ext2)" \
  "/dev/zram1 $WREAL ext4 rw 0 0:/dev/zram1 (ext4)"; do
  reset; mounts "${m%%:*}"
  JM_SETUP_ALLOW_SMALL_DISK=1 run_plain --yes --dir "$D"
  [ "$rc" = 1 ] && grep -q "juicemount-setup: $D is on a RAM disk (${m#*:}, mounted at $WREAL), which loses everything at the next restart; pick a folder on a data pool or volume with --dir" "$WORK/err" &&
    nothing_written "$D" && ! grep -q 'releases/' "$FAKE_LOG" || fail "RAM disk ${m%%:*} refused"
done
reset; mounts "tmpfs /cow tmpfs rw 0 0" "overlay $WREAL overlay rw,lowerdir=/ro,upperdir=/cow/upper,workdir=/cow/work 0 0"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "is on a RAM disk (an overlay whose changes live on tmpfs, mounted at $WREAL)" "$WORK/err" && nothing_written "$D" || fail "overlay over tmpfs refused"
reset; mounts "/dev/ram0 /c\\040w ext2 rw 0 0" "overlay $WREAL overlay rw,upperdir=/c\\040w/up,workdir=/c\\040w/wk 0 0"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "RAM disk (an overlay whose changes live on /dev/ram0 (ext2), mounted at $WREAL)" "$WORK/err" || fail "overlay over /dev/ram0 (escaped space) refused"
reset; echo "/dev/sdb1 $WREAL/elsewhere ext4 rw 0 0" > "$WORK/proc/mounts"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "mounts names no disk that holds $WREAL, so juicemount-setup cannot check" "$WORK/err" && nothing_written "$D" || fail "no mount for the folder: refused"
reset; mounts "/dev/sdb1 /cow ext4 rw 0 0" "overlay $WREAL overlay rw,lowerdir=/ro,upperdir=/cow/upper,workdir=/cow/work 0 0" "tmpfs $WREAL/elsewhere tmpfs rw 0 0"
run_plain --dry-run --dir "$D"
[ "$rc" = 0 ] || fail "overlay on a real disk, beside a tmpfs at a longer path, accepted (rc=$rc)"
ok "a RAM disk (tmpfs, ramfs, /dev/ramN, zram, overlay over tmpfs) is refused before any download; an overlay on a disk is not"

# 33. The TrueNAS boot pool and a small system disk are refused for a new
#     install; JM_SETUP_ALLOW_SMALL_DISK lets a test machine past the size;
#     a started install on a small disk still starts.
reset; mounts "boot-pool/ROOT/25.04 $WREAL zfs rw 0 0"
run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "$D is on the TrueNAS boot pool (boot-pool/ROOT/25.04), the system disk; pass --pool" "$WORK/err" && nothing_written "$D" || fail "boot pool refused"
mounts "/dev/md0 $WREAL ext4 rw 0 0"
FAKE_DF="2400000 1000000 1400000" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "$D is on a disk too small for JuiceMount (ext4 at $WREAL: 2.3 GB, 1.3 GB free; it needs at least 16 GB with 4 GB free), which is usually the system disk; pick a folder" "$WORK/err" &&
  nothing_written "$D" || fail "2.3 GB system disk refused"
FAKE_DF="1000000000 999000000 1000000" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q '953.7 GB, 1.0 GB free' "$WORK/err" || fail "a large disk with 1 GB free refused"
FAKE_DF="2400000 1000000 1400000" JM_SETUP_ALLOW_SMALL_DISK=1 run_plain --dry-run --dir "$D"
[ "$rc" = 0 ] && grep -q 'WARNING: .* is on a small disk (2.3 GB, 1.3 GB free); going on because JM_SETUP_ALLOW_SMALL_DISK=1' "$WORK/err" || fail "JM_SETUP_ALLOW_SMALL_DISK=1 lets a small disk past"
mounts
run_plain --yes --dir "$D"
[ "$rc" = 0 ] || fail "install on a large disk (rc=$rc)"
FAKE_DF="2400000 1000000 1400000" run_plain --dir "$D"
[ "$rc" = 0 ] && grep -q 'Sign-in key:' "$WORK/out" || fail "a started install on a small disk is not refused"
FAKE_DF="2400000 1000000 1400000" FAKE_REDIS_RUNNING=true FAKE_RENDERED_ACL="$NEW_ACL" run_plain --upgrade --yes --dir "$D"
[ "$rc" = 0 ] && grep -q 'Sign-in key:' "$WORK/out" || fail "--upgrade on a small disk is not refused (rc=$rc)"
ok "the boot pool and a small or full disk are refused for a new install, with the size; a started install is not"

# 34. /dev/fuse: checked on every run, with what to do.
reset
JM_SETUP_FUSE_DEV="$WORK/nofuse" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "$WORK/nofuse is missing although this kernel has FUSE.*mknod -m 666 $WORK/nofuse c 10 229" "$WORK/err" && nothing_written "$D" || fail "missing device node: mknod"
printf 'nodev\tproc\n' > "$WORK/proc/filesystems"
JM_SETUP_FUSE_DEV="$WORK/nofuse" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q "this system has not loaded FUSE.*Run 'modprobe fuse' as root.*modules-load.d" "$WORK/err" && nothing_written "$D" || fail "no FUSE: modprobe"
: > "$WORK/nofuse"
JM_SETUP_FUSE_DEV="$WORK/nofuse" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'exists but is not a device' "$WORK/err" || fail "a plain file is not /dev/fuse"
rm "$WORK/nofuse"; ln -s "$WORK/gone" "$WORK/nofuse"
JM_SETUP_FUSE_DEV="$WORK/nofuse" run_plain --yes --dir "$D"
[ "$rc" = 1 ] && grep -q 'exists but is not a device' "$WORK/err" || fail "a broken link is not /dev/fuse"
printf 'nodev\tfuse\n' > "$WORK/proc/filesystems"; rm "$WORK/nofuse"
ok "a missing /dev/fuse stops setup before it writes, saying to load FUSE or create the device"

# 35. The media worker's memory follows the machine's memory.
for m in 67108864:24576:2048 8388608:3072:768 2097152:768:192 1048576:512:128; do
  reset; echo "MemTotal: ${m%%:*} kB" > "$WORK/proc/meminfo"
  run_plain --yes --dir "$D"
  lim="${m#*:}"; res="${lim#*:}"; lim="${lim%%:*}"
  [ "$rc" = 0 ] && [ "$(envval "$D/compose/.env" JM_FARM_MEM_LIMIT)" = "${lim}m" ] && [ "$(envval "$D/compose/.env" JM_FARM_MEM_RESERVATION)" = "${res}m" ] &&
    grep -q "Memory: .* GB; media worker limit $lim MB (reserved $res MB)" "$WORK/err" || fail "memory ${m%%:*} kB: limit ${lim}m, reserved ${res}m"
  if [ "${m%%:*}" -lt 3500000 ]; then grep -q 'WARNING: *JuiceMount wants at least 4 GB' "$WORK/err" || fail "warning below 4 GB"
  else ! grep -q 'wants at least 4 GB' "$WORK/err" || fail "no warning at ${m%%:*} kB"; fi
done
reset; : > "$WORK/proc/meminfo"
run_plain --yes --dir "$D"
[ "$rc" = 0 ] && ! grep -q '^JM_FARM_MEM' "$D/compose/.env" || fail "unknown memory keeps the compose defaults"
echo 'MemTotal:       67108864 kB' > "$WORK/proc/meminfo"
ok "a new install sizes the media worker's memory to the machine (3/8, at least 512 MB; reserve a quarter, at most 2 GB)"

# 36. No bash 4 construct in setup or lib/: QNAP's shell is bash 3.2. The
#     whole suite also runs under it (docker run bash:3.2).
if grep -nE '\b(mapfile|readarray|coproc)\b|(declare|local|typeset) -[a-zA-Z]*[An]|\$\{[A-Za-z_][A-Za-z0-9_]*(\[[^]]*\])?(,,?|\^\^?)\}|\|&|&>>|\$\{[A-Za-z_][A-Za-z0-9_]*@[QEPAaUuLK]\}|\bwait -n\b|EPOCH(SECONDS|REALTIME)|shopt -s (globstar|lastpipe)' \
  "$SCRIPT" "$HERE"/lib/*.sh | grep -vE '^[^:]+:[0-9]+:[[:space:]]*#' > "$WORK/bash4"; then fail "bash 4 only: $(cat "$WORK/bash4")"; fi
ok "juicemount-setup.sh and lib/ use no bash 4 construct"

# 37. BusyBox (QNAP): realpath without -m, or none, and find without -quit.
eval "$(sed -n '/^real_sh()/,/^}/p' "$SCRIPT")"
mkdir -p "$WORK/rp/a/b"; ln -s "$WREAL/rp/a/b" "$WORK/rp/ln"; ln -s .. "$WORK/rp/a/b/up"; ln -s /nonexistent/x "$WORK/rp/dang"
for c in "$WREAL/rp/ln/c/../d:$WREAL/rp/a/b/d" "$WREAL/rp/ln/up/b/./x:$WREAL/rp/a/b/x" "$WREAL/rp/dang/y:/nonexistent/x/y" \
  "rp/ln/..:$WREAL/rp/a" "/../..:/" "$WREAL/rp//a///b/:$WREAL/rp/a/b" "$WREAL/rp/ln/../../rp:$WREAL/rp/rp"; do
  got="$(cd "$WREAL" && real_sh "${c%%:*}")"
  [ "$got" = "${c#*:}" ] || fail "real_sh ${c%%:*} is '$got', want '${c#*:}'"
  if realpath -m / >/dev/null 2>&1; then [ "$(cd "$WREAL" && realpath -m -- "${c%%:*}")" = "$got" ] || fail "real_sh ${c%%:*} differs from GNU realpath -m"; fi
done
real_find="$(command -v find)"; real_rp="$(command -v realpath || true)"
mkdir -p "$WORK/bin-bb" "$WORK/share-real/full/x"; ln -s "$WREAL/share-real" "$WORK/share"; : > "$WORK/share-real/full/x/y"
cat > "$WORK/bin-bb/find" <<SH
#!/bin/sh
for a; do [ "\$a" != -quit ] || { echo "find: unrecognized: -quit" >&2; exit 1; }; done
exec $real_find "\$@"
SH
for rp in busybox missing; do
  # BusyBox 1.38 takes -m and -- for paths: it fails, yet prints each one that exists.
  if [ "$rp" = busybox ]; then cat <<SH
#!/bin/sh
[ "\$1" = -m ] || exec $real_rp "\$@"
for a; do if [ -e "\$a" ]; then $real_rp "\$a"; else echo "realpath: \$a: No such file or directory" >&2; fi; done; exit 1
SH
  else printf '#!/bin/sh\necho "realpath: not found" >&2; exit 127\n'; fi > "$WORK/bin-bb/realpath"
  chmod +x "$WORK/bin-bb/"*
  reset; save_fakes; rm -rf "$WORK/share-real/jm"
  set +e
  (cd "$WORK" && PATH="$WORK/bin-bb:$PLAIN:$PATH" setsid bash "$SCRIPT" --host nas.example --yes --dir share/jm/../jm > "$WORK/out" 2> "$WORK/err" < /dev/null); rc=$?
  set -e
  [ "$rc" = 0 ] && [ -f "$WREAL/share-real/jm/compose/.env" ] && grep -q -- "- $WREAL/share-real/jm/redis:/data" "$WREAL/share-real/jm/compose/docker-compose.yml" ||
    fail "$rp realpath: --dir through a link installs at the real folder (rc=$rc)"
  reset; save_fakes
  set +e
  PATH="$WORK/bin-bb:$PLAIN:$PATH" setsid bash "$SCRIPT" --host nas.example --yes --dir "$WORK/share/full" > "$WORK/out" 2> "$WORK/err" < /dev/null; rc=$?
  set -e
  [ "$rc" = 1 ] && grep -q 'already holds files but no JuiceMount settings' "$WORK/err" && [ ! -e "$WORK/share-real/full/compose" ] ||
    fail "$rp realpath, find without -quit: a folder with files refused"
done
ok "without GNU realpath -m or find -quit: --dir resolves links and .., and a folder with files is still refused"

echo "juicemount-setup tests: $pass passed"
