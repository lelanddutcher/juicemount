#!/usr/bin/env python3
"""Enforce the per-PR net test-line growth ratchet (+400 net test lines).

Counts net added lines (additions minus deletions) across test files in a pull
request diff (`base...head`), excluding `third_party/`. Non-pull_request events
(push, schedule, workflow_dispatch) exit 0 cleanly.

A PR exceeding the budget may opt in with a justification trailer on a single
line in either the PR description (via the PR_BODY environment variable) or any
commit message in `base..head`:

    Test-Budget-Override: <reason with at least 8 non-whitespace chars>
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MAX_NET_LINES = 400
MIN_OVERRIDE_NON_WS_CHARS = 8
OVERRIDE_LINE_RE = re.compile(r"^\s*Test-Budget-Override\s*:[ \t]*(.*)$", re.IGNORECASE)


@dataclass(frozen=True)
class FileStat:
    path: str
    added: int
    deleted: int

    @property
    def net(self) -> int:
        return self.added - self.deleted


def _norm(path: str) -> str:
    p = path.replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.lstrip("/")


def is_test_file(path: str) -> bool:
    """Return True for tracked test files outside third_party/."""
    p = _norm(path)
    if not p or p.startswith("third_party/"):
        return False
    name = Path(p).name
    return (
        name.endswith("_test.go")
        or name.endswith("Tests.swift")
        or name.endswith("Test.swift")
        or name.endswith(".test.sh")
        or (name.startswith("test_") and name.endswith(".py"))
        or name.endswith("_test.py")
    )


def find_override_reason(text: str | None) -> str | None:
    """Return the first valid Test-Budget-Override reason found in text, or None."""
    if not text:
        return None
    for line in text.splitlines():
        m = OVERRIDE_LINE_RE.match(line)
        if not m:
            continue
        reason = m.group(1).strip()
        non_ws = "".join(reason.split())
        if len(non_ws) >= MIN_OVERRIDE_NON_WS_CHARS:
            return reason
    return None


def parse_numstat_z(raw: bytes) -> list[FileStat]:
    """Parse `git diff --numstat --no-renames -z` output."""
    stats: list[FileStat] = []
    for entry in raw.split(b"\x00"):
        if not entry:
            continue
        parts = entry.split(b"\t", 2)
        if len(parts) != 3:
            continue
        added_b, deleted_b, path_b = parts
        if added_b == b"-" or deleted_b == b"-":
            continue
        try:
            added = int(added_b)
            deleted = int(deleted_b)
        except ValueError:
            continue
        path = _norm(path_b.decode("utf-8", errors="surrogateescape"))
        if path:
            stats.append(FileStat(path=path, added=added, deleted=deleted))
    return stats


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


def diff_test_stats(root: Path, base_sha: str, head_sha: str) -> list[FileStat]:
    """Return FileStat entries for changed test files between base_sha and head_sha."""
    if _git_exists(root, base_sha) and _git_exists(root, head_sha):
        diff_spec = f"{base_sha}...{head_sha}"
    elif _git_exists(root, "HEAD^1") and _git_exists(root, "HEAD^2"):
        diff_spec = "HEAD^1..HEAD"
    else:
        raise RuntimeError(
            f"cannot resolve git diff range (base={base_sha!r}, head={head_sha!r})"
        )

    proc = subprocess.run(
        [
            "git",
            "-c",
            "core.quotePath=false",
            "diff",
            "--numstat",
            "--no-renames",
            "-z",
            diff_spec,
        ],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git diff failed for {diff_spec}: {err}")

    return [s for s in parse_numstat_z(proc.stdout) if is_test_file(s.path)]


def commit_messages_in_range(root: Path, base_sha: str, head_sha: str) -> str:
    """Return concatenated commit messages in base_sha..head_sha (or HEAD^1..HEAD)."""
    if _git_exists(root, base_sha) and _git_exists(root, head_sha):
        log_range = f"{base_sha}..{head_sha}"
    elif _git_exists(root, "HEAD^1") and _git_exists(root, "HEAD^2"):
        log_range = "HEAD^1..HEAD"
    else:
        return ""
    proc = subprocess.run(
        ["git", "log", "--format=%B", log_range],
        cwd=root,
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if proc.returncode != 0:
        return ""
    return proc.stdout


def evaluate_budget(
    stats: list[FileStat],
    max_net_lines: int = DEFAULT_MAX_NET_LINES,
    pr_body: str | None = None,
    commit_messages: str | None = None,
) -> tuple[bool, str]:
    """Evaluate test-line budget. Returns (passed, human_readable_message)."""
    total_added = sum(s.added for s in stats)
    total_deleted = sum(s.deleted for s in stats)
    net = total_added - total_deleted

    if net <= max_net_lines:
        return (
            True,
            f"OK: test-line budget passed ({net:+d} net test lines across {len(stats)} file(s): "
            f"+{total_added}/-{total_deleted}, limit +{max_net_lines})",
        )

    pr_reason = find_override_reason(pr_body)
    if pr_reason is not None:
        return (
            True,
            f"OK: test-line budget override accepted from PR body "
            f"({net:+d} net test lines, limit +{max_net_lines}): {pr_reason}",
        )

    commit_reason = find_override_reason(commit_messages)
    if commit_reason is not None:
        return (
            True,
            f"OK: test-line budget override accepted from commit message "
            f"({net:+d} net test lines, limit +{max_net_lines}): {commit_reason}",
        )

    top = sorted(stats, key=lambda s: (-s.net, -s.added, s.path))[:15]
    lines = [
        f"ERROR: PR adds {net:+d} net test lines (+{total_added}/-{total_deleted} across "
        f"{len(stats)} test file(s)), exceeding the +{max_net_lines} per-PR test-line budget.",
        "",
        "Top offending test files:",
    ]
    for s in top:
        lines.append(f"  {s.net:+6d} net (+{s.added}/-{s.deleted})  {s.path}")
    if len(stats) > len(top):
        lines.append(f"  ... ({len(stats) - len(top)} more test file(s))")
    lines.extend([
        "",
        "To resolve this check:",
        "  1. Split large test additions into smaller PRs or consolidate redundant test code, OR",
        "  2. Add a single-line justification in the PR description or a commit message:",
        f"       Test-Budget-Override: <why >+{max_net_lines} net test lines are needed (at least {MIN_OVERRIDE_NON_WS_CHARS} non-whitespace chars)>",
    ])
    return False, "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=ROOT)
    p.add_argument("--event-name", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    p.add_argument("--base-sha", default=os.environ.get("PR_BASE_SHA", ""))
    p.add_argument("--head-sha", default=os.environ.get("PR_HEAD_SHA", ""))
    p.add_argument("--max-net-lines", type=int, default=DEFAULT_MAX_NET_LINES)
    p.add_argument(
        "--pr-body-env",
        default="PR_BODY",
        help="Environment variable name holding the PR description (default: PR_BODY)",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.event_name != "pull_request":
        print(
            f"ci-test-budget: skipping for event={args.event_name or 'local'} "
            "(enforced on pull_request only)"
        )
        return 0

    try:
        stats = diff_test_stats(args.root.resolve(), args.base_sha, args.head_sha)
    except RuntimeError as exc:
        print(f"ERROR: ci-test-budget: {exc}", file=sys.stderr)
        return 1

    pr_body = os.environ.get(args.pr_body_env, "")
    commit_msgs = commit_messages_in_range(args.root.resolve(), args.base_sha, args.head_sha)
    passed, message = evaluate_budget(
        stats,
        max_net_lines=args.max_net_lines,
        pr_body=pr_body,
        commit_messages=commit_msgs,
    )
    stream = sys.stdout if passed else sys.stderr
    print(message, file=stream)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
