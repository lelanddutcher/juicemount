#!/usr/bin/env bash
# Blueprint Tier-0 Go static proof gate (fast, blocking, stdlib-only parser).
# Exits non-zero on new/unbaselined findings; see internal/tier0proof/proof.go.
# Suppress one justified finding with: //tier0:allow <rule>: <reason 8+ chars>
# Regenerate the debt ratchet after fixing old findings: --write-baseline
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

exec go run ./cmd/jm-tier0proof --root "$root" "$@"
