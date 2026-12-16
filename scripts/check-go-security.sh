#!/usr/bin/env bash
# Scan shipped Go module graphs with the compiler used by the build.
# The bundled CLI has its own go.mod; scanning the root cannot cover it.
#
# Usage:
#   scripts/check-go-security.sh               # full root ./... + bundled juicefs
#   scripts/check-go-security.sh --mac-shipped # macOS app Go binaries + bundled juicefs
set -euo pipefail

mode=full
case "${1:-}" in
  "") ;;
  --mac-shipped)
    mode=mac-shipped
    shift
    ;;
  *)
    printf 'usage: %s [--mac-shipped]\n' "$0" >&2
    exit 2
    ;;
esac
if [ $# -gt 0 ]; then
  printf 'usage: %s [--mac-shipped]\n' "$0" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
export GOWORK=off GOTOOLCHAIN=local

IFS=$'\t' read -r module version tags < <(
  python3 -I -B - third_party/juicefs/SOURCE.json <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
print(f"{m['module']}\t{m['version']}\t{m['binary']['tags']}")
PY
)

archive="$(go env GOMODCACHE)/cache/download/${module}/@v/${version}.zip"
verify_args=()
if [ -f "$archive" ]; then
  verify_args=(--archive "$archive")
elif [ "${CI:-}" = "true" ] || [ "${CI:-}" = "1" ] || [ "${JM_REQUIRE_UPSTREAM_ARCHIVE:-}" = "1" ]; then
  printf 'ERROR: upstream JuiceFS archive missing (%s); run scripts/fetch-upstream-juicefs-archive.sh first\n' "$archive" >&2
  exit 1
else
  printf 'WARNING: upstream JuiceFS archive absent (%s); verifying recorded hashes only\n' "$archive" >&2
fi
python3 scripts/verify-juicefs-sdk.py "${verify_args[@]}"

printf 'Security scan compiler: '
go version

if [ "$mode" = mac-shipped ]; then
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 \
    ./bridge \
    ./cmd/juicemount-unmountd \
    ./cmd/juicemount-mount-probe \
    ./cmd/juicemount-mcp
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 -tags serviceclient ./bridge
else
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 ./...
fi

cd third_party/juicefs
go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 -tags "$tags" .
