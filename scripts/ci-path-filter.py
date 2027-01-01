#!/usr/bin/env python3
"""Classify changed paths for fine-grained CI job gating.

Fail-open by design:
- Non-pull_request events (push to main/codex/**, nightly schedule, workflow_dispatch)
  always run every job.
- Missing commits, empty diffs, git diff errors, workflow/filter edits, go.mod/go.sum,
  third_party/, and unknown paths fail open and trigger all applicable jobs.
- Import-graph safety: internal/respproxy/ is directly imported by nfs/link.go (and
  transitively by bridge/), so internal/respproxy/ triggers mac-app and mac-nfs in
  addition to Linux and setup-e2e jobs.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

GATE_KEYS = (
    "run_go_vet",
    "run_linux",
    "run_mac_app",
    "run_nfs_and_race",
    "run_mac_nfs",
    "run_linux_tagged",
    "run_setup_e2e",
    "run_uninstall_tests",
)

FORCE_ALL_EXACT = frozenset({
    ".github/workflows/ci.yml",
    "scripts/ci-path-filter.py",
})

DOC_ONLY_EXACT = frozenset({
    "LICENSE",
    "NOTICE",
    ".gitignore",
    ".githooks/README.md",
    ".github/PULL_REQUEST_TEMPLATE.md",
})
DOC_ONLY_PREFIXES = (
    ".github/ISSUE_TEMPLATE/",
    "assets/readme/",
)
DOC_ASSET_EXTENSIONS = (".md", ".png", ".jpg", ".jpeg", ".webp", ".svg", ".txt")

APP_UI_ONLY_PREFIXES = (
    "app/JuiceMount/",
    "logos/",
)

# Server-only packages/binaries proven (via `go list`) NOT imported by ./nfs,
# ./bridge, or any macOS app binary built by scripts/build-app.sh.
# Note: internal/respproxy/ and internal/farm/ ARE imported by ./nfs and ./bridge,
# so they intentionally remain fail-open (NOT listed here).
SERVER_ONLY_NON_MAC_PREFIXES = (
    "server/",
    "internal/farmqueue/",
    "internal/manager/",
    "cmd/jm-respproxy/",
    "cmd/juicemount-manager/",
    "cmd/jmfarm/",
    "cmd/jm-manager/",
    "cmd/jm-farm/",
)

SETUP_E2E_PREFIXES = (
    "server/",
    "internal/respproxy/",
    "cmd/jm-respproxy/",
)

GO_VET_SCRIPTS = frozenset({
    "scripts/ci-path-filter.py",
    "scripts/check-repo-hygiene.py",
    "scripts/tier0-proof.sh",
    "scripts/tier0-proof-baseline.json",
})

SHARD_SCRIPTS = frozenset({
    "scripts/ci-path-filter.py",
    "scripts/go-test-shard.sh",
    "scripts/shard_tests.py",
    "scripts/nfs-test-weights.json",
})

TAGGED_SCRIPTS = frozenset({
    "scripts/ci-path-filter.py",
    "scripts/tagged-tests.py",
    "scripts/test-navigation-latency.sh",
})

# Scripts invoked by the mac-app job or scripts/build-app.sh.
MAC_APP_SCRIPTS = frozenset({
    "scripts/ci-path-filter.py",
    "scripts/fetch-upstream-juicefs-archive.sh",
    "scripts/test-release-security-regressions.py",
    "scripts/tagged-tests.py",
    "scripts/test-kernel-navigation-latency.py",
    "scripts/build-app.sh",
    "scripts/build-bundled-juicefs.sh",
    "scripts/build-cli.sh",
    "scripts/build-consumer-contract-probe.sh",
    "scripts/check-go-security.sh",
    "scripts/verify-build.sh",
    "scripts/verify-codesign-runtime.sh",
    "scripts/verify-macos26-artifact.py",
    "scripts/verify-service-stamp.py",
    "scripts/verify-juicefs-sdk.py",
    "scripts/run-swift-probes.sh",
    "scripts/test_verify_build.py",
    "scripts/test_verify_codesign_runtime.py",
    "scripts/test_verify_macos26_artifact.py",
    "scripts/test_build_app_output_guard.py",
    "scripts/test_build_number_ledger.py",
    "scripts/com.juicemount.agent.plist",
    "scripts/com.juicemount.serving.plist",
    "scripts/com.juicemount.unmountd.plist",
    "scripts/svg2png.swift",
    "scripts/install.sh",
    "scripts/uninstall.sh",
    "scripts/test_install.py",
    "scripts/test_uninstall.py",
})

UNINSTALL_TEST_SCRIPTS = frozenset({
    "scripts/uninstall.sh",
    "scripts/test_uninstall.py",
})


def _all_gates(value: bool) -> dict[str, bool]:
    return {k: value for k in GATE_KEYS}


def _norm(path: str) -> str:
    p = path.replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.lstrip("/")


def is_doc_only(path: str) -> bool:
    """Return True only for explicit documentation/metadata paths never asserted by Go tests."""
    p = _norm(path)
    if not p or p.startswith("third_party/"):
        return False
    if p in DOC_ONLY_EXACT or p.startswith(DOC_ONLY_PREFIXES):
        return True
    if "/" not in p and p.endswith(".md"):
        return True
    if p.startswith("docs/") and p.endswith(DOC_ASSET_EXTENSIONS):
        return True
    if p.startswith("skills/") and p.endswith(".md"):
        return True
    if p.startswith(".github/") and p.endswith(".md"):
        return True
    return False


def is_app_ui_only(path: str) -> bool:
    p = _norm(path)
    return not p.endswith(".go") and p.startswith(APP_UI_ONLY_PREFIXES)


def is_manager_static_only(path: str) -> bool:
    p = _norm(path)
    return p.startswith("internal/manager/static/") and not p.endswith(".go")


def is_other_workflow_or_hook(path: str) -> bool:
    p = _norm(path)
    return p.startswith(".githooks/") or (
        p.startswith(".github/workflows/") and p != ".github/workflows/ci.yml"
    )


def needs_go_vet(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_app_ui_only(p) or is_manager_static_only(p) or is_other_workflow_or_hook(p):
        return False
    if p.startswith("server/") and not p.endswith(".go"):
        return False
    if p.startswith("scripts/") and not p.endswith(".go") and p not in GO_VET_SCRIPTS:
        return False
    return True


def needs_linux(path: str) -> bool:
    p = _norm(path)
    return not is_doc_only(p) and not is_app_ui_only(p)


def needs_mac_app(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_other_workflow_or_hook(p):
        return False
    if p.startswith(SERVER_ONLY_NON_MAC_PREFIXES):
        return False
    if p.startswith("scripts/") and not p.endswith(".go") and p not in MAC_APP_SCRIPTS:
        return False
    return True


def needs_nfs_and_race(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_app_ui_only(p) or is_manager_static_only(p) or is_other_workflow_or_hook(p):
        return False
    if p.startswith("server/") and not p.endswith(".go"):
        return False
    if p.startswith("scripts/") and not p.endswith(".go") and p not in SHARD_SCRIPTS:
        return False
    return True


def needs_mac_nfs(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_app_ui_only(p) or is_other_workflow_or_hook(p):
        return False
    if p.startswith(SERVER_ONLY_NON_MAC_PREFIXES):
        return False
    if p.startswith("scripts/") and not p.endswith(".go") and p not in SHARD_SCRIPTS:
        return False
    return True


def needs_linux_tagged(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_app_ui_only(p) or is_manager_static_only(p) or is_other_workflow_or_hook(p):
        return False
    if p.startswith("server/") and not p.startswith("server/respproxy/"):
        return False
    if p.startswith("scripts/") and not p.endswith(".go") and p not in TAGGED_SCRIPTS:
        return False
    return True


def needs_setup_e2e(path: str) -> bool:
    p = _norm(path)
    return p in FORCE_ALL_EXACT or p.startswith(SETUP_E2E_PREFIXES)


def needs_uninstall_tests(path: str) -> bool:
    p = _norm(path)
    return p in FORCE_ALL_EXACT or p in UNINSTALL_TEST_SCRIPTS


def classify_paths(changed_files: list[str] | None, event_name: str) -> dict[str, bool]:
    """Return job gate booleans for the given event and changed file list."""
    if event_name != "pull_request":
        return _all_gates(True)
    if not changed_files:
        return _all_gates(True)
    normed = [_norm(f) for f in changed_files if _norm(f)]
    if not normed:
        return _all_gates(True)
    if any(p in FORCE_ALL_EXACT for p in normed):
        return _all_gates(True)
    if all(is_doc_only(p) for p in normed):
        return _all_gates(False)

    return {
        "run_go_vet": any(needs_go_vet(p) for p in normed),
        "run_linux": any(needs_linux(p) for p in normed),
        "run_mac_app": any(needs_mac_app(p) for p in normed),
        "run_nfs_and_race": any(needs_nfs_and_race(p) for p in normed),
        "run_mac_nfs": any(needs_mac_nfs(p) for p in normed),
        "run_linux_tagged": any(needs_linux_tagged(p) for p in normed),
        "run_setup_e2e": any(needs_setup_e2e(p) for p in normed),
        "run_uninstall_tests": any(needs_uninstall_tests(p) for p in normed),
    }


def _git_exists(root: Path, rev: str) -> bool:
    if not rev:
        return False
    proc = subprocess.run(
        ["git", "cat-file", "-e", f"{rev}^{{commit}}"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    return proc.returncode == 0


def changed_files_for_pr(root: Path, base_sha: str, head_sha: str) -> list[str] | None:
    if _git_exists(root, base_sha) and _git_exists(root, head_sha):
        diff_spec = f"{base_sha}...{head_sha}"
    elif _git_exists(root, "HEAD^1") and _git_exists(root, "HEAD^2"):
        # Fallback for GitHub pull_request synthetic merge commit if base/head SHAs were omitted.
        diff_spec = "HEAD^1..HEAD"
    else:
        return None
    # --no-renames ensures a rename out of code into docs still reports the deleted code path;
    # -c core.quotePath=false -z preserves non-ASCII and whitespace filenames verbatim.
    proc = subprocess.run(
        ["git", "-c", "core.quotePath=false", "diff", "--no-renames", "--name-only", "-z", diff_spec],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    return [
        raw.decode("utf-8", errors="surrogateescape")
        for raw in proc.stdout.split(b"\x00")
        if raw
    ]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=ROOT)
    p.add_argument("--event-name", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    p.add_argument("--base-sha", default=os.environ.get("PR_BASE_SHA", ""))
    p.add_argument("--head-sha", default=os.environ.get("PR_HEAD_SHA", ""))
    p.add_argument("--files", nargs="*", help="Explicit changed file list (bypasses git diff)")
    p.add_argument("--github-output", type=Path, help="Append key=value outputs to this file")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.files is not None:
        files: list[str] | None = args.files
    elif args.event_name == "pull_request":
        files = changed_files_for_pr(args.root.resolve(), args.base_sha, args.head_sha)
    else:
        files = None

    gates = classify_paths(files, args.event_name)
    lines = [f"{k}={'true' if v else 'false'}" for k, v in gates.items()]
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as fh:
            for line in lines:
                fh.write(line + "\n")
    count = len(files) if files is not None else -1
    summary = ", ".join(lines)
    print(f"ci-path-filter (event={args.event_name or 'local'}, changed_files={count}): {summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
