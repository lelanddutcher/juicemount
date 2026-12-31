#!/usr/bin/env bash
# Blueprint Tier-0 Go static proof gate (fast, blocking, stdlib-only parser).
# Exits non-zero on new/unbaselined findings; see internal/tier0proof/proof.go.
# Suppress one justified finding with: //tier0:allow <rule>: <reason 8+ chars>
# Shrink the debt ratchet after fixing old findings: --prune-baseline
# Bootstrap once: --write-baseline (never allowed to grow the baseline in CI)
# Intentional rule widening: Tier0-Baseline-Override: <reason 8+ chars> (PR body or commit message)
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

exec go run ./cmd/jm-tier0proof --root "$root" "$@"
