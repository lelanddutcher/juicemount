#!/usr/bin/env bash
# A Mac enrols at the real Manager, is refused before the approval, and writes
# and reads a file through the real Redis proxy after it
# (TestH8BE2EEnrollApproveWriteThroughProxy). Nothing is mounted.
#
#   JM_REDIS_OPTIONS_SERVER=<redis-server> JM_TEST_JUICEFS_BIN=<juicefs> \
#     test/enrollment-e2e/run.sh <empty folder>
#
# Needs jq. Everything listens on 127.0.0.1 and stops with the script.
set -euo pipefail
work=$(mkdir -p "$1" && cd "$1" && pwd)
redis=${JM_REDIS_OPTIONS_SERVER:?} juicefs=${JM_TEST_JUICEFS_BIN:?}
cd "$(dirname "$0")/../.."

pids=()
stop() {
  status=$?
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
  wait
  if [ "$status" != 0 ]; then tail -n 30 "$work"/*.log; fi
}
trap stop EXIT

read -r redis_port proxy_port stats_port manager_port < <(python3 - <<'PY'
import socket
held = [socket.create_server(("127.0.0.1", 0)) for _ in range(4)]
print(*[s.getsockname()[1] for s in held])
PY
)
waits() { # what, command...
  what=$1; shift
  for _ in $(seq 100); do if "$@" >/dev/null 2>&1; then return; fi; sleep 0.1; done
  echo "$what does not answer" >&2; exit 1
}
answers() { (exec 3<>"/dev/tcp/127.0.0.1/$1"); }

go build -o "$work/jm-respproxy" ./cmd/jm-respproxy
go build -o "$work/juicemount-manager" ./cmd/juicemount-manager

mkdir -p "$work"/{redis,proxy,run,state,bucket,sources,home}
secret() { printf '%0.sab' $(seq 20); printf '%s' "$1"; } # only for this run, on this machine
"$redis" --bind 127.0.0.1 --port "$redis_port" --save '' --appendonly no --dir "$work/redis" >"$work/redis.log" 2>&1 & pids+=($!)
waits Redis answers "$redis_port"
HOME="$work/home" "$juicefs" format --storage file --bucket "$work/bucket/" --no-update \
  "redis://127.0.0.1:$redis_port/1" zpool >"$work/format.log" 2>&1
python3 - "$redis_port" "$(secret upstream)" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
s.sendall(f"ACL SETUSER jm-proxy reset on >{sys.argv[2]} ~* &* +@all\r\n".encode())
assert s.recv(100) == b"+OK\r\n"
PY

JM_RESPPROXY_DIR="$work/proxy" JM_RESPPROXY_RUN_DIR="$work/run" JM_RESPPROXY_MODE=enforce \
  JM_RESPPROXY_UPSTREAM="127.0.0.1:$redis_port" JM_RESPPROXY_LISTEN="127.0.0.1:$proxy_port" \
  JM_RESPPROXY_STATS="127.0.0.1:$stats_port" JM_RESPPROXY_BIN="$work/jm-respproxy" \
  JM_RESPPROXY_UPSTREAM_PASSWORD="$(secret upstream)" JM_PROXY_FARM_PASSWORD="$(secret farm)" \
  JM_PROXY_MANAGER_PASSWORD="$(secret manager)" JM_PROXY_BG_PASSWORD="$(secret bg)" \
  JM_PROXY_WEBDAV_PASSWORD="$(secret webdav)" JM_PROXY_ADMIN_PASSWORD="$(secret admin)" \
  sh server/respproxy/entrypoint.sh >"$work/proxy.log" 2>&1 & proxy=$!; pids+=("$proxy")
waits "the proxy" answers "$proxy_port"

HOME="$work/home" PATH="$(dirname "$juicefs"):$PATH" JM_RESPPROXY_DIR="$work/proxy" \
  JM_META_PASSWORD="$(secret manager)" JM_ADMIN_KEY="$(secret key)" \
  JM_OBJ_CLIENT_ACCESS_KEY=jm-client JM_OBJ_CLIENT_SECRET_KEY="$(secret object)" \
  "$work/juicemount-manager" --listen "127.0.0.1:$manager_port" --juicefs "$juicefs" \
  --meta "redis://manager@127.0.0.1:$proxy_port/1" --vol-name zpool \
  --source-roots "$work/sources" --state-file "$work/state/jobs.json" >"$work/manager.log" 2>&1 & pids+=($!)
waits "the Manager" answers "$manager_port"
# The proxy says every 2 seconds that it is there; without that no approval.
waits "the proxy's handshake" test -s "$work/proxy/reload.heartbeat"

JM_E2E_MANAGER="http://127.0.0.1:$manager_port" JM_E2E_ADMIN_KEY="$(secret key)" \
  JM_E2E_PROXY="127.0.0.1:$proxy_port" JM_E2E_PROXY_PID="$proxy" JM_E2E_JUICEFS="$juicefs" \
  JM_E2E_DIR="$work" JM_E2E_PROXY_DIR="$work/proxy" JM_E2E_ACK_LOOP=1 \
  python3 scripts/tagged-tests.py run --tags h8b_e2e ./bridge
