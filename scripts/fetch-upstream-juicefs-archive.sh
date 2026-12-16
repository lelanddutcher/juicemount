#!/usr/bin/env bash
# Ensure the upstream JuiceFS module ZIP pinned by third_party/juicefs/SOURCE.json
# exists in GOMODCACHE (bypassing root go.mod's local replace directive) and
# verify its dirhash against SOURCE.json before printing its path.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
manifest="$root/third_party/juicefs/SOURCE.json"

IFS=$'\t' read -r module version expected_sum < <(
  python3 -I -B - "$manifest" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
print(f"{m['module']}\t{m['version']}\t{m['module_sum']}")
PY
)

modcache="$(cd "$root" && GOWORK=off GOTOOLCHAIN=local go env GOMODCACHE)"
if [ -z "$modcache" ]; then
  echo "ERROR: could not resolve GOMODCACHE" >&2
  exit 1
fi

verify_archive() {
  python3 -I -B - "$1" "$2" <<'PY'
import base64, hashlib, sys, zipfile

archive, expected = sys.argv[1], sys.argv[2]
try:
    with zipfile.ZipFile(archive) as zipped:
        h = hashlib.sha256()
        for name in sorted(zipped.namelist()):
            digest = hashlib.sha256(zipped.read(name)).hexdigest()
            h.update((digest + "  " + name + "\n").encode())
except (OSError, zipfile.BadZipFile) as exc:
    sys.exit(f"ERROR: upstream archive unreadable ({archive}): {exc}")
actual = "h1:" + base64.b64encode(h.digest()).decode()
if actual != expected:
    sys.exit(f"ERROR: upstream archive checksum mismatch: got {actual}, want {expected}")
PY
}

download_archive() {
  local scratch
  scratch="$(mktemp -d)"
  (
    trap 'rm -rf "$scratch"' EXIT
    cd "$scratch"
    GOWORK=off GOTOOLCHAIN=local go mod download "${module}@${version}"
  )
}

archive="${modcache}/cache/download/${module}/@v/${version}.zip"
if [ -f "$archive" ]; then
  if ! verify_archive "$archive" "$expected_sum" 2>/dev/null; then
    printf 'WARNING: cached upstream archive failed verification (%s); removing and re-downloading once\n' "$archive" >&2
    chmod u+w "$(dirname "$archive")" "$archive" 2>/dev/null || true
    rm -f "$archive"
    download_archive
  fi
else
  download_archive
fi

if [ ! -f "$archive" ]; then
  printf 'ERROR: upstream archive missing after download: %s\n' "$archive" >&2
  exit 1
fi

verify_archive "$archive" "$expected_sum"
printf '%s\n' "$archive"
