#!/bin/sh
# Runs the feed lab in one private container. See README.md.
#   run.sh OUT [feed-lab flags]
# JM_LAB_FEED_BIN tests a feed-lab binary that was built elsewhere (an older
# commit). JM_LAB_RESPPROXY puts a jm-respproxy binary between the clients and
# Redis, as on a server. JM_LAB_JUICEFS_IMAGE is any Alpine image with juicefs and fuse3.
set -eu
out=${1:?output folder}; shift
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$out"; out=$(cd "$out" && pwd)
bin=${JM_LAB_FEED_BIN:-}
if [ -z "$bin" ]; then
  bin=$out/feed-lab
  (cd "$root" && CGO_ENABLED=1 go build -tags netgo,osusergo -ldflags '-extldflags "-static"' -o "$bin" ./test/feed-lab)
fi
image=jm-feed-lab:local
printf 'FROM %s\nRUN apk add --no-cache redis\n' "${JM_LAB_JUICEFS_IMAGE:-jm-two-client:local}" | docker build -q -t "$image" - >/dev/null
name=${JM_LAB_NAME:-jm-feed-lab-$$}
# A juicefs that waits for its own mount cannot be killed, and then the container
# cannot be removed: end the container's mounts first.
end() {
  docker exec "$name" sh -c 'umount -f /mnt/* 2>/dev/null; pkill -9 juicefs' >/dev/null 2>&1 || true
  docker rm -f "$name" >/dev/null 2>&1 || true
}
trap end EXIT INT TERM
if [ -n "${JM_LAB_RESPPROXY:-}" ]; then
  set -- -respproxy /respproxy "$@"
fi
docker run --rm --name "$name" --init --network none --cpus 4 \
  --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor=unconfined \
  -v "$bin":/feed-lab:ro -v "${JM_LAB_RESPPROXY:-/dev/null}":/respproxy:ro -v "$out":/out --tmpfs /work:exec,size=8g \
  --entrypoint sh "$image" -c \
  '/feed-lab "$@"; s=$?; for d in /work/run/*; do n=$(basename "$d"); mkdir -p "/out/run/$n"; cp "$d"/*.log "$d/result.json" "/out/run/$n/" 2>/dev/null; done; cp /work/table.md /work/*.log /out/ 2>/dev/null; chown -R '"$(id -u):$(id -g)"' /out; pkill -9 juicefs; umount -l /mnt/* 2>/dev/null; exit $s' sh "$@"
