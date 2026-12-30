#!/usr/bin/env python3
"""Unit tests for scripts/check-repo-hygiene.py."""
from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parent / "check-repo-hygiene.py"
ROOT = SCRIPT.parents[1]


def load_checker():
    spec = importlib.util.spec_from_file_location("check_repo_hygiene", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


hygiene = load_checker()


def write_tree(root: Path, files: dict[str, str | bytes]) -> None:
    for rel, content in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            path.write_bytes(content)
        else:
            path.write_text(content, encoding="utf-8")


def git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def init_git_repo(root: Path) -> None:
    git(root, "init", "-q")
    git(root, "config", "user.name", "Test User")
    git(root, "config", "user.email", "test@example.com")


class CheckRepoHygieneTest(unittest.TestCase):
    def rules(self, files: dict[str, str | bytes]) -> list[str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_tree(root, files)
            _, violations = hygiene.scan_repo(root)
            return [v.rule for v in violations]

    def test_current_repo_passes_cleanly(self):
        scanned, violations = hygiene.scan_repo(ROOT)
        self.assertGreater(scanned, 2000)
        self.assertEqual(
            violations,
            [],
            "Unexpected violations on current repo:\n" + "\n".join(v.format() for v in violations),
        )

    def test_excludes_third_party_juicefs(self):
        bad_home = "/ho" + "me/devperson/work/file.go"
        bad_ip = "100." + "88.42.7"
        self.assertEqual(
            self.rules({
                "third_party/juicefs/pkg/sample.go": f"package p\n// {bad_home} {bad_ip}\n",
                "README.md": "Public documentation.\n",
            }),
            [],
        )

    def test_blocks_personal_home_paths_and_allows_placeholders(self):
        bad_linux = "/ho" + "me/devperson/project"
        bad_macos = "/Us" + "ers/devperson/Library"
        bad_macos_lower = "/us" + "ers/devperson/project"
        bad_win = "C:\\Us" + "ers\\devperson\\project"
        for payload in (
            f"Run from {bad_linux}\n",
            f"Open {bad_macos}\n",
            f"Open {bad_macos_lower};\n",
            f"<{bad_linux}>\n",
            f"Open {bad_win}\n",
        ):
            with self.subTest(payload=payload):
                self.assertEqual(
                    self.rules({"docs/guide.md": payload}),
                    ["personal-home-path"],
                )

        # Contract fixture allowlist applies only to metadata_db_path lines, not arbitrary lines.
        self.assertEqual(
            self.rules({"contract/spec/control-plane.md": f"See {bad_macos}\n"}),
            ["personal-home-path"],
        )
        self.assertEqual(
            self.rules({
                "docs/guide.md": "Run from /home/user/project or /Users/USER/Developer\n",
                "pkg/sample_test.go": 'package p\nconst a = "/home/me/x"\nconst b = "/Users/alice/y"\n',
                "contract/fixtures/whoami/cli.json": '{"metadata_db_path": "' + bad_macos + '"}\n',
            }),
            [],
        )

    def test_blocks_internal_workspace_and_private_state_paths(self):
        dot_wt_abs = "/.tool" + "/worktrees/demo/x"
        dot_wt_rel = ".tool" + "/worktrees/demo/x"
        priv_state_dash = "juicemount-private-" + "state/notes.md"
        priv_state_under = "juicemount_ops_" + "state/notes.md"
        for payload in (dot_wt_abs, dot_wt_rel, priv_state_dash, priv_state_under):
            with self.subTest(payload=payload):
                self.assertEqual(
                    self.rules({"docs/notes.md": f"See {payload}\n"}),
                    ["internal-workspace-path"],
                )
        # Shipped Docker volume names remain allowed.
        self.assertEqual(
            self.rules({
                "server/docker-compose.link.yml": "volumes:\n  juicemount-link-state: {}\n",
                "docs/JUICEFARM.md": "-v /path/to/juicefarm-state:/state\n",
            }),
            [],
        )

    def test_blocks_private_tailnet_and_lan_ips(self):
        tailnet_host = "100." + "88.42.7"
        tailnet_base = "100." + "64.0.1"
        tailnet_magic = "100." + "100.1.1"
        lan_host = "192." + "168.42.7"
        lan_doc_example = "192." + "168.1.20"
        # Real tailnet IPs are blocked everywhere, including tests and bridge/diagnose_test.go.
        self.assertEqual(
            self.rules({"pkg/net_test.go": f'package p\nconst ip = "{tailnet_host}"\n'}),
            ["private-tailnet-ip"],
        )
        self.assertEqual(
            self.rules({"bridge/diagnose_test.go": f'package b\nconst ip = "{tailnet_host}"\n'}),
            ["private-tailnet-ip"],
        )
        # Base-subnet tailnet IPs are allowed in tests but blocked in prod/docs.
        self.assertEqual(
            self.rules({"pkg/net.go": f'package p\nconst ip = "{tailnet_base}"\n'}),
            ["private-tailnet-ip"],
        )
        self.assertEqual(
            self.rules({
                "pkg/net.go": 'package p\nconst cidr = "100.64.0.0/10"\n',
                "pkg/net_test.go": f'package p\nconst ip = "{tailnet_base}"\nconst dns = "{tailnet_magic}"\n',
            }),
            [],
        )
        # 192.168.x.y is blocked in prod/scripts/docs (and non-example IPs in INSTALL-TrueNAS.md).
        for path in ("pkg/net.go", "scripts/demo.sh", "README.md", ".github/workflows/ci.yml", "server/INSTALL-TrueNAS.md"):
            with self.subTest(path=path):
                self.assertEqual(
                    self.rules({path: f"# host {lan_host}\n"}),
                    ["private-lan-ip"],
                )
        self.assertEqual(
            self.rules({
                "pkg/net.go": 'package p\nconst cidr = "192.168.0.0/24"\n',
                "pkg/net_test.go": f'package p\nconst ip = "{lan_host}"\n',
                "test/demo.py": f'HOST = "{lan_host}"\n',
                "server/INSTALL-TrueNAS.md": f"Manager URL: http://{lan_doc_example}:30190\n",
            }),
            [],
        )

    def test_blocks_ai_attribution_in_files_and_commits(self):
        co_author = "Co-Authored-" + "By: Bot <bot@example.com>"
        gen_footer = "Generated " + "with Claude Code"
        ai_email_a = "noreply@" + "anthropic.com"
        ai_email_b = "noreply@" + "openai.com"
        for content in (
            f"Hello\n{co_author}\n",
            f"// {co_author}\n",
            f"# {co_author}\n",
            f"> {co_author}\n",
            f"Hello\n{gen_footer}\n",
            f"// {gen_footer}\n",
            f"Contact {ai_email_a}\n",
            f"Contact {ai_email_b}\n",
        ):
            with self.subTest(content=content):
                self.assertEqual(
                    self.rules({"README.md": content}),
                    ["ai-attribution-footer"],
                )
        # Normal prose mentioning tools or crypto generation (plus long punctuation dividers) is allowed and fast.
        self.assertEqual(
            self.rules({
                "docs/agent-mcp.md": "Claude Code starts it and talks over stdio.\n" + "-" * 200 + "\n",
                "internal/manager/crypto.go": "package m\n// Nonce generated with crypto/rand.\n// " + "=" * 200 + "\n",
            }),
            [],
        )
        # Commit-range check catches AI trailers in git history.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            write_tree(root, {"README.md": "base\n"})
            git(root, "add", "README.md")
            git(root, "commit", "-q", "-m", "Base commit")
            base = git(root, "rev-parse", "HEAD")

            write_tree(root, {"README.md": "clean update\n"})
            git(root, "add", "README.md")
            git(root, "commit", "-q", "-m", "Clean change")
            clean_head = git(root, "rev-parse", "HEAD")
            self.assertEqual(hygiene.check_commit_messages(root, f"{base}..{clean_head}"), [])

            write_tree(root, {"README.md": "bad commit msg\n"})
            git(root, "add", "README.md")
            git(
                root,
                "commit",
                "-q",
                "-m",
                "Add feature\n\n" + "Co-Authored-" + "By: Assistant <" + ai_email_a + ">",
            )
            bad_head = git(root, "rev-parse", "HEAD")
            bad = hygiene.check_commit_messages(root, f"{base}..{bad_head}")
            self.assertTrue(bad)
            self.assertTrue(all(v.rule == "ai-attribution-footer" for v in bad))

    def test_blocks_stray_files_binaries_symlinks_and_conflict_markers(self):
        self.assertIn("stray-scratch-file", self.rules({".DS_Store": "x"}))
        self.assertIn("stray-scratch-file", self.rules({"pkg/._ghost": "x"}))
        self.assertIn("stray-scratch-file", self.rules({".env": "SECRET=1\n"}))
        self.assertIn("stray-scratch-file", self.rules({"go.work": "go 1.26\n"}))
        self.assertIn("stray-scratch-file", self.rules({"docs/OPEN_BUGS.md": "notes\n"}))
        self.assertIn("stray-scratch-file", self.rules({"docs/screenshots/ui.png": b"\x89PNG\r\n\x1a\n"}))
        self.assertIn("stray-scratch-file", self.rules({"server/compose.local.yml": "services: {}\n"}))
        self.assertEqual(self.rules({".env.example": "JM_ADMIN_KEY=placeholder\n"}), [])

        # Broken tracked symlink with forbidden filename must still be caught.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            os.symlink("/nonexistent/target", root / ".env")
            git(root, "add", ".env")
            _, violations = hygiene.scan_repo(root)
            self.assertEqual([v.rule for v in violations], ["stray-scratch-file"])

        self.assertEqual(
            self.rules({"scripts/straybin": b"\x7fELF\x02\x01\x01\x00" + b"\x00" * 32}),
            ["stray-compiled-binary"],
        )
        self.assertEqual(
            self.rules({"scripts/macbin": b"\xcf\xfa\xed\xfe" + b"\x00" * 32}),
            ["stray-compiled-binary"],
        )
        # PNG/WebP images remain allowed.
        self.assertEqual(
            self.rules({"logos/sample.png": b"\x89PNG\r\n\x1a\n" + b"\x00" * 32}),
            [],
        )

        conflict = "<" * 7 + " HEAD\na\n" + "=" * 7 + "\nb\n" + ">" * 7 + " other\n"
        self.assertEqual(
            self.rules({"README.md": conflict}),
            ["merge-conflict-marker", "merge-conflict-marker", "merge-conflict-marker"],
        )
        # Markdown Setext heading underline is not a conflict marker.
        self.assertEqual(
            self.rules({"README.md": "Heading\n" + "=" * 7 + "\n"}),
            [],
        )

    def test_blocks_go_static_antipatterns_including_edge_bypasses(self):
        # Direct /tmp writes (including inline comments, after float literal, and MkdirTemp subpath).
        for src in (
            'package p\nfunc f() { _ = os.WriteFile("/tmp/x", nil, 0600) }\n',
            'package p\nfunc f() { _ = os.WriteFile(/*c*/ "/tmp/x", nil, 0600) }\n',
            'package p\nfunc f(x float64) { if x == 1.0 { _ = os.WriteFile("/tmp/x", nil, 0600) } }\n',
            'package p\nfunc f() { _, _ = os.MkdirTemp("/tmp/sub", "jm-") }\n',
        ):
            with self.subTest(rule="hardcoded-tmp-write", src=src):
                self.assertEqual(self.rules({"pkg/a_test.go": src}), ["hardcoded-tmp-write"])

        # Exact "/tmp" MkdirTemp workaround for short Unix sockets remains allowed.
        self.assertEqual(
            self.rules({"pkg/a_test.go": 'package p\nfunc f() { _, _ = os.MkdirTemp("/tmp", "jmh-") }\n'}),
            [],
        )

        # Shell exec bypass variants (multi-flag -e -c, -ceu, zsh, float-literal precedence).
        for src in (
            'package p\nfunc f() { exec.Command("sh", "-c", "echo hi") }\n',
            'package p\nfunc f() { exec.Command("sh", "-e", "-c", "id") }\n',
            'package p\nfunc f() { exec.Command("bash", "-euo", "pipefail", "-c", "id") }\n',
            'package p\nfunc f() { exec.Command("sh", "-ceu", "id") }\n',
            'package p\nfunc f() { exec.Command("zsh", "-c", "id") }\n',
            'package p\nfunc f() { exec.CommandContext(ctx, "/bin/bash", "-c", cmd) }\n',
            'package p\nfunc f(x float64) { if x == 1.0 { exec.Command("sh", "-c", "id") } }\n',
        ):
            with self.subTest(rule="go-unsafe-shell-exec", src=src):
                self.assertEqual(self.rules({"pkg/a.go": src}), ["go-unsafe-shell-exec"])

        # TLS verification disable via struct literal, assignment, or inline comment.
        for src in (
            "package p\nvar c = tls.Config{InsecureSkipVerify: true}\n",
            "package p\nvar c = tls.Config{InsecureSkipVerify: /* c */ true}\n",
            "package p\nfunc f(c *tls.Config) { c.InsecureSkipVerify = true }\n",
        ):
            with self.subTest(rule="go-insecure-tls", src=src):
                self.assertEqual(self.rules({"pkg/a.go": src}), ["go-insecure-tls"])

        # Default http client & context.TODO (including after float literal 1.0).
        for src in (
            'package p\nfunc f() { _, _ = http.Get("https://example.com") }\n',
            'package p\nfunc f(x float64) { if x == 1.0 { _, _ = http.Get("https://example.com") } }\n',
            'package p\nfunc f() { x := 1.0\n_, _ = http.Get("https://example.com"); _ = x }\n',
            "package p\nvar c = http.DefaultClient\n",
        ):
            with self.subTest(rule="go-default-http-client", src=src):
                self.assertEqual(self.rules({"pkg/a.go": src}), ["go-default-http-client"])

        for src in (
            "package p\nfunc f() { _ = context.TODO() }\n",
            "package p\nfunc f(x float64) { if x == 1.0 { _ = context.TODO() } }\n",
        ):
            with self.subTest(rule="go-context-todo", src=src):
                self.assertEqual(self.rules({"pkg/a.go": src}), ["go-context-todo"])

        self.assertEqual(
            self.rules({"pkg/a.go": 'package p\nimport "io/ioutil"\n'}),
            ["go-deprecated-ioutil"],
        )

        # Legacy +build variants (0, 1, or multiple spaces).
        for tag in ("//+build linux", "// +build linux", "//  +build linux"):
            with self.subTest(tag=tag):
                self.assertEqual(
                    self.rules({"pkg/a.go": f"{tag}\n\npackage p\n"}),
                    ["go-legacy-build-tag"],
                )

        # Comments, method calls (m.http.Get), and test files must not false-positive.
        self.assertEqual(
            self.rules({
                "pkg/clean.go": (
                    "//go:build linux\n"
                    "package p\n"
                    '// Never use exec.Command("sh", "-c", x), http.Get(u), context.TODO(), InsecureSkipVerify = true, "io/ioutil"\n'
                    '/* os.WriteFile("/tmp/x", nil, 0600) */\n'
                    'func f(m *M) { _, _ = m.http.Get("https://example.com") }\n'
                ),
                "pkg/clean_test.go": (
                    "package p\n"
                    "var _ = tls.Config{InsecureSkipVerify: true}\n"
                    'func t() { _ = context.TODO(); _, _ = http.Get("http://127.0.0.1"); exec.Command("sh", "-c", "true") }\n'
                ),
            }),
            [],
        )

    def test_blocks_bad_go_mod_replace_and_workflow_issues(self):
        for mod in (
            "module x\nreplace foo v1.0.0 => ../local-foo\n",
            'module x\nreplace foo v1.0.0 => "../local-foo"\n',
            "module x\nreplace(\n\tfoo v1.0.0 => ../local-foo\n)\n",
        ):
            with self.subTest(mod=mod):
                self.assertEqual(self.rules({"go.mod": mod}), ["go-mod-local-replace"])

        self.assertEqual(
            self.rules({"go.mod": "module x\nreplace github.com/juicedata/juicefs v1.3.1 => ./third_party/juicefs\n"}),
            [],
        )

        # Unpinned action (standard, multiline, and flow mapping) + edited trigger + invalid YAML.
        self.assertEqual(
            self.rules({
                ".github/workflows/bad.yml": (
                    "name: bad\n"
                    "on:\n"
                    "  pull_request:\n"
                    "    types: [opened, edited]\n"
                    "jobs:\n"
                    "  j:\n"
                    "    runs-on: ubuntu-latest\n"
                    "    steps:\n"
                    "      - uses: actions/checkout@v4\n"
                )
            }),
            ["workflow-unpinned-action", "workflow-pr-edited-trigger"],
        )
        self.assertEqual(
            self.rules({
                ".github/workflows/multiline.yml": (
                    "name: m\n"
                    "on: push\n"
                    "jobs:\n"
                    "  j:\n"
                    "    runs-on: ubuntu-latest\n"
                    "    steps:\n"
                    "      - uses:\n"
                    "          actions/checkout@v4\n"
                    "      - { uses: actions/setup-go@v5 }\n"
                )
            }),
            ["workflow-unpinned-action", "workflow-unpinned-action"],
        )
        self.assertEqual(
            self.rules({".github/workflows/broken.yml": "name: broken\non: [unterminated\n"}),
            ["workflow-invalid-yaml"],
        )
        self.assertEqual(
            self.rules({
                ".github/workflows/good.yml": (
                    "name: good\n"
                    "on:\n"
                    "  pull_request:\n"
                    "    types: [opened, synchronize, reopened, ready_for_review]\n"
                    "jobs:\n"
                    "  j:\n"
                    "    runs-on: ubuntu-latest\n"
                    "    steps:\n"
                    "      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1\n"
                    "      - run: |\n"
                    "          echo 'uses: example/not-an-action@v1'\n"
                )
            }),
            [],
        )

    def test_diff_scoped_gofmt_skips_preexisting_drift_and_catches_unicode(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            init_git_repo(root)
            # One pre-existing unformatted file and one clean file on base branch.
            write_tree(root, {
                "legacy.go": "package p\nfunc   legacy( )  {}\n",
                "clean.go": "package p\n\nfunc clean() {}\n",
            })
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Base")
            base = git(root, "rev-parse", "HEAD")

            # Editing a pre-existing unformatted file cleanly without reformatting unrelated lines must NOT fail.
            write_tree(root, {"legacy.go": "package p\nfunc   legacy( )  {}\n\nfunc added() {}\n"})
            git(root, "add", "legacy.go")
            git(root, "commit", "-q", "-m", "Touch legacy file")
            head_legacy = git(root, "rev-parse", "HEAD")
            self.assertEqual(hygiene.check_gofmt_range(root, f"{base}...{head_legacy}"), [])

            # Adding an unformatted unicode .go file and breaking a clean-at-base file MUST fail.
            write_tree(root, {
                "caf\u00e9.go": "package p\nfunc   bad( )  {}\n",
                "clean.go": "package p\nfunc   clean( )  {}\n",
            })
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Introduce new formatting drift")
            head_bad = git(root, "rev-parse", "HEAD")
            bad = hygiene.check_gofmt_range(root, f"{base}...{head_bad}")
            self.assertEqual(
                sorted((v.path, v.rule) for v in bad),
                [("caf\u00e9.go", "go-gofmt"), ("clean.go", "go-gofmt")],
            )

            # Fixing the new/regressed files makes the check pass even while legacy.go stays unformatted.
            write_tree(root, {
                "caf\u00e9.go": "package p\n\nfunc bad() {}\n",
                "clean.go": "package p\n\nfunc clean() {}\n",
            })
            git(root, "add", ".")
            git(root, "commit", "-q", "-m", "Format new and regressed files")
            head_good = git(root, "rev-parse", "HEAD")
            self.assertEqual(hygiene.check_gofmt_range(root, f"{base}...{head_good}"), [])


if __name__ == "__main__":
    unittest.main()
