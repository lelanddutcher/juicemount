#!/usr/bin/env python3
"""Classify changed paths for CI fast-path gating.

Fail-open by design:
- Non-pull_request events (push to main/codex/**, workflow_dispatch) run every job.
- Missing commits or git diff errors fail open and run every job.
- Pure docs/README/markdown PRs run only the fast hygiene check and ci-gate.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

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
    # Top-level Markdown files (README.md, CHANGELOG.md, CONTRIBUTING.md, etc.).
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
    return p.startswith(APP_UI_ONLY_PREFIXES)


def is_non_go_only(path: str) -> bool:
    p = _norm(path)
    if is_doc_only(p) or is_app_ui_only(p):
        return True
    if p.startswith(".githooks/"):
        return True
    if p.startswith("server/") and not p.endswith(".go"):
        return True
    if p.startswith(".github/workflows/") and p != ".github/workflows/ci.yml":
        return True
    return False


def triggers_setup_e2e(path: str) -> bool:
    p = _norm(path)
    return p.startswith("server/") or p in (
        ".github/workflows/ci.yml",
        "scripts/ci-path-filter.py",
    )


def classify_paths(changed_files: list[str] | None, event_name: str) -> dict[str, bool]:
    """Return job gate booleans for the given event and changed file list."""
    if event_name != "pull_request":
        return {
            "run_code": True,
            "run_go_vet": True,
            "run_nfs_and_race": True,
            "run_setup_e2e": True,
        }
    if not changed_files:
        # Fail open if git diff returned nothing or could not be computed.
        return {
            "run_code": True,
            "run_go_vet": True,
            "run_nfs_and_race": True,
            "run_setup_e2e": True,
        }
    normed = [_norm(f) for f in changed_files if _norm(f)]
    if not normed:
        return {
            "run_code": True,
            "run_go_vet": True,
            "run_nfs_and_race": True,
            "run_setup_e2e": True,
        }

    run_code = any(not is_doc_only(p) for p in normed)
    if not run_code:
        return {
            "run_code": False,
            "run_go_vet": False,
            "run_nfs_and_race": False,
            "run_setup_e2e": False,
        }

    run_go_vet = any(not is_non_go_only(p) for p in normed)
    run_nfs_and_race = any(not is_doc_only(p) and not is_app_ui_only(p) for p in normed)
    run_setup_e2e = any(triggers_setup_e2e(p) for p in normed)
    return {
        "run_code": True,
        "run_go_vet": run_go_vet,
        "run_nfs_and_race": run_nfs_and_race,
        "run_setup_e2e": run_setup_e2e,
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
