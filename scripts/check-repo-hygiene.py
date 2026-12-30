#!/usr/bin/env python3
"""Fast blocking public-repo hygiene and static lint checks.

Excludes third_party/juicefs (verified separately by scripts/verify-juicefs-sdk.py).
Designed to run in a few seconds locally and as the first gate job in CI.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import ipaddress
from pathlib import Path
import posixpath
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
EXCLUDED_PREFIXES = ("third_party/juicefs/", ".git/")
DEFAULT_GO_TAGS = "nosqlite,nomysql,nopg,notikv,nobadger,noetcd"

# Placeholder usernames permitted in example paths and unit tests.
ALLOWED_LINUX_USERS = frozenset({
    "user", "me", "alice", "bob", "test", "example", "runner",
    "ubuntu", "labsftp", "ci", "app", "dev", "you", "yourname",
})
ALLOWED_MACOS_USERS = frozenset({
    "user", "alice", "bob", "ann", "someone", "other", "test",
    "example", "runner", "x", "u", "ci", "dev", "you", "yourname",
})

# Pre-existing contract fixtures on main that retain historical sample paths on metadata_db_path lines.
LEGACY_MACOS_USER_ALLOWLIST = frozenset({
    "contract/fixtures/whoami/cli.json",
    "contract/fixtures/whoami/gui.json",
    "contract/spec/control-plane.md",
})

# Pre-existing doc example IP in server/INSTALL-TrueNAS.md (exact IP allowlist).
LAN_IP_DOC_ALLOWLIST: dict[str, frozenset[ipaddress.IPv4Address]] = {
    "server/INSTALL-TrueNAS.md": frozenset({ipaddress.IPv4Address(bytes((192, 168, 1, 20)))}),
}

# Pre-existing route-table fixture IP in bridge/diagnose_test.go (exact IP allowlist).
TAILNET_IP_FIXTURE_ALLOWLIST: dict[str, frozenset[ipaddress.IPv4Address]] = {
    "bridge/diagnose_test.go": frozenset({ipaddress.IPv4Address(bytes((100, 87, 11, 4)))}),
}

# Shipped Docker volume name that legitimately ends in "-state".
ALLOWED_STATE_VOLUME_NAMES = frozenset({
    "juicemount-link-state",
})

# Allowed local-path replace directives in root go.mod.
ALLOWED_LOCAL_MOD_REPLACES = frozenset({
    "./third_party/juicefs",
})

# Compiled binary magic prefixes (ELF, Mach-O 32/64/fat, Unix ar archive).
BINARY_MAGIC_PREFIXES: tuple[tuple[bytes, str], ...] = (
    (b"\x7fELF", "ELF executable/object"),
    (b"\xfe\xed\xfa\xce", "Mach-O 32-bit binary"),
    (b"\xfe\xed\xfa\xcf", "Mach-O 64-bit binary"),
    (b"\xce\xfa\xed\xfe", "Mach-O 32-bit (LE) binary"),
    (b"\xcf\xfa\xed\xfe", "Mach-O 64-bit (LE) binary"),
    (b"\xca\xfe\xba\xbe", "Mach-O universal/Java binary"),
    (b"!<arch>\n", "static archive"),
)

# Stray scratch, secret, or internal-only filenames that must never be tracked.
STRAY_SUFFIXES = (
    ".swp", ".swo", ".orig", ".rej", ".bak", ".tmp", ".pyc",
    ".out", ".test", ".exe", ".dll", ".dylib", ".so", ".a",
    ".local.yml", ".local.yaml",
)
STRAY_BASENAMES = frozenset({
    ".DS_Store",
    "credentials.md",
    "go.work",
    "go.work.sum",
    "compose temp.yml",
})
STRAY_EXACT_PATHS = frozenset({
    "docs/STATE.md",
    "docs/OPEN_BUGS.md",
    "docs/LAUNCH_PLAN.md",
    "docs/VISION.md",
    "docs/README_DRAFT.md",
    "docs/QA-procedure.md",
})
STRAY_DIR_PREFIXES = (
    ".claude/",
    "secrets/",
    "VISION/",
    "docs/ROADMAP/",
    "docs/COMPETITIVE/",
    "docs/screenshots/",
)

HOME_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])/(home|Users)/([A-Za-z0-9._-]+)(?=/|\\|$|[\s\"'`:,)\]}<>;&|])",
    re.IGNORECASE,
)
WIN_HOME_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_.-])[A-Za-z]:\\Users\\([A-Za-z0-9._-]+)(?=\\|/|$|[\s\"'`:,)\]}<>;&|])",
    re.IGNORECASE,
)
DOT_WORKTREE_PATH_RE = re.compile(r"(?<![A-Za-z0-9_-])\.[A-Za-z0-9_-]+/worktrees/", re.IGNORECASE)
JM_STATE_RE = re.compile(
    r"(?<![A-Za-z0-9_-])juicemount(?:[_-][a-z0-9]+)*[_-]state(?![A-Za-z0-9_-])",
    re.IGNORECASE,
)
IPV4_RE = re.compile(r"(?<![\d.])(\d{1,3}(?:\.\d{1,3}){3})(?:/(\d{1,2}))?(?![\d.])")

AI_TOOL_PAT = r"(?:claude|anthropic|gemini|antigravity|openai|chatgpt|copilot|cursor|codex)"
CO_AUTHORED_LINE_RE = re.compile(r"^[ \t]*(?:(?://|<!--|[#*>-])[ \t]*)*Co-Authored-By:", re.IGNORECASE)
CO_AUTHORED_AI_RE = re.compile(rf"^[ \t]*Co-Authored-By:.*{AI_TOOL_PAT}", re.IGNORECASE)
GENERATED_WITH_AI_RE = re.compile(
    rf"^[ \t]*(?:(?://|<!--|[#*>-])[ \t]*)*(?:[^\w\s]+[ \t]+)?Generated (?:with|by)\b.*{AI_TOOL_PAT}",
    re.IGNORECASE,
)
AI_NOREPLY_EMAIL_RE = re.compile(
    r"(?:(?:noreply|claude)@anthropic\.com|copilot@github\.com|(?:noreply|codex)@openai\.com)",
    re.IGNORECASE,
)

CONFLICT_START_RE = re.compile(r"^<{7}(?:\s|$)")
CONFLICT_SEP_RE = re.compile(r"^={7}$")
CONFLICT_END_RE = re.compile(r"^>{7}(?:\s|$)")

LEGACY_BUILD_TAG_RE = re.compile(r"^//\s*\+build(?:\s|$)")
SHELL_NAMES = frozenset({"sh", "bash", "zsh", "dash", "ksh"})
SHELL_C_FLAG_RE = re.compile(r"^-[A-Za-z]*c[A-Za-z]*$")

# Complete C-speed Go lexical tokenizer: preserves comments, strings, numbers, idents, and all punctuation/operators.
GO_TOKEN_RE = re.compile(
    r"(?P<COMMENT>//[^\n]*|/\*[\s\S]*?(?:\*/|$))"
    r"|(?P<STRING>`[^`]*`|\"(?:\\.|[^\"\\\n])*\"|'(?:\\.|[^'\\\n])*')"
    r"|(?P<NUMBER>\b0[xXoObB][0-9a-fA-F_]+|\b\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?)"
    r"|(?P<IDENT>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<PUNCT>\.\.\.|:=|==|!=|<=|>=|&&|\|\||<-|[^\s])"
)

WORKFLOW_USES_RE = re.compile(r"^\s*-?\s*uses:\s*([^\s#]+)")
FULL_SHA_PIN_RE = re.compile(r"@[0-9a-f]{40}$")

GO_MOD_REPLACE_BLOCK_RE = re.compile(r"^replace\s*\(")
GO_MOD_REPLACE_LINE_RE = re.compile(r"=>\s*(\S+)")

CGNAT_NET = ipaddress.IPv4Network("100.64.0.0/10")
CGNAT_TEST_BASE_NET = ipaddress.IPv4Network("100.64.0.0/24")
CGNAT_TEST_MAGIC_NET = ipaddress.IPv4Network("100.100.0.0/16")
LAN_192_168_NET = ipaddress.IPv4Network("192.168.0.0/16")
ALLOWED_SUBNET_CIDRS = frozenset({
    (CGNAT_NET.network_address, "10"),
    (CGNAT_TEST_BASE_NET.network_address, "24"),
    (CGNAT_TEST_MAGIC_NET.network_address, "16"),
    (LAN_192_168_NET.network_address, "16"),
    (LAN_192_168_NET.network_address, "24"),
})


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    rule: str
    message: str

    def format(self) -> str:
        loc = f"{self.path}:{self.line}" if self.line > 0 else self.path
        return f"{loc}: [{self.rule}] {self.message}"


@dataclass(frozen=True)
class GoToken:
    kind: str  # "IDENT", "STRING", "NUMBER", "PUNCT", "COMMENT"
    text: str
    line: int


def _is_excluded(rel: str) -> bool:
    return rel.startswith(EXCLUDED_PREFIXES)


def _is_test_file(rel: str) -> bool:
    return (
        rel.endswith("_test.go")
        or rel.startswith("test/")
        or rel.startswith("app/JuiceMount/Tests/")
    )


def _is_prod_go_file(rel: str) -> bool:
    return rel.endswith(".go") and not rel.endswith("_test.go") and not rel.startswith("test/")


def _norm_rel(path: str) -> str:
    p = path.replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    return p.lstrip("/")


def list_repo_files(root: Path, explicit_files: list[str] | None = None) -> list[str]:
    if explicit_files is not None:
        return sorted(
            _norm_rel(f)
            for f in explicit_files
            if not _is_excluded(_norm_rel(f))
        )
    if (root / ".git").exists():
        proc = subprocess.run(
            ["git", "-c", "core.quotePath=false", "ls-files", "-z"],
            cwd=root,
            capture_output=True,
            check=False,
        )
        if proc.returncode == 0:
            out = [
                raw.decode("utf-8", errors="surrogateescape")
                for raw in proc.stdout.split(b"\x00")
                if raw
            ]
            return sorted(
                f
                for f in out
                if not _is_excluded(f) and ((root / f).is_file() or (root / f).is_symlink())
            )
    files: list[str] = []
    for path in sorted(root.rglob("*")):
        if not (path.is_file() or path.is_symlink()):
            continue
        rel = path.relative_to(root).as_posix()
        if not _is_excluded(rel):
            files.append(rel)
    return files


def check_filename(rel: str) -> list[Violation]:
    violations: list[Violation] = []
    name = Path(rel).name
    if (
        name in STRAY_BASENAMES
        or name.startswith("._")
        or rel in STRAY_EXACT_PATHS
        or rel.startswith(STRAY_DIR_PREFIXES)
        or "/.claude/" in f"/{rel}"
        or (rel.startswith("docs/HANDOFF_") and rel.endswith(".md"))
        or any(name.endswith(sfx) for sfx in STRAY_SUFFIXES)
        or (name == ".env" or (name.startswith(".env.") and name != ".env.example"))
    ):
        violations.append(
            Violation(
                rel,
                0,
                "stray-scratch-file",
                "stray scratch, secret, or internal-only file must not be tracked in this public repository",
            )
        )
    return violations


def check_binary_header(rel: str, head: bytes) -> list[Violation]:
    for magic, label in BINARY_MAGIC_PREFIXES:
        if head.startswith(magic):
            return [
                Violation(
                    rel,
                    0,
                    "stray-compiled-binary",
                    f"tracked {label} detected; remove compiled artifacts from git",
                )
            ]
    if head.startswith(b"MZ") and len(head) >= 64:
        pe_off = int.from_bytes(head[60:64], "little")
        if 0 < pe_off <= len(head) - 4 and head[pe_off : pe_off + 4] == b"PE\x00\x00":
            return [
                Violation(
                    rel,
                    0,
                    "stray-compiled-binary",
                    "tracked Windows PE executable detected; remove compiled artifacts from git",
                )
            ]
    return []


def check_text_hygiene(rel: str, text: str) -> list[Violation]:
    low = text.lower()
    has_conflict = "<" * 7 in text or ">" * 7 in text
    has_home = "/home/" in low or "/users/" in low or ":\\users\\" in low
    has_dot_wt = "/worktrees/" in low
    has_jm_state = "juicemount" in low and ("-state" in low or "_state" in low)
    has_ip = "100." in text or "192.168." in text
    has_ai = (
        ("co-authored-" + "by:") in low
        or "generated with" in low
        or "generated by" in low
        or ("@anthropic" + ".com") in low
        or ("@github" + ".com") in low
        or ("@openai" + ".com") in low
    )
    if not (has_conflict or has_home or has_dot_wt or has_jm_state or has_ip or has_ai):
        return []

    violations: list[Violation] = []
    in_conflict = False
    is_test = _is_test_file(rel)

    for line_no, line in enumerate(text.splitlines(), 1):
        line_low = line.lower()

        # 1. Merge conflict markers.
        if has_conflict:
            if CONFLICT_START_RE.match(line):
                in_conflict = True
                violations.append(
                    Violation(rel, line_no, "merge-conflict-marker", "unresolved git merge conflict marker")
                )
            elif in_conflict and CONFLICT_SEP_RE.match(line):
                violations.append(
                    Violation(rel, line_no, "merge-conflict-marker", "unresolved git merge conflict separator")
                )
            elif CONFLICT_END_RE.match(line):
                in_conflict = False
                violations.append(
                    Violation(rel, line_no, "merge-conflict-marker", "unresolved git merge conflict marker")
                )

        # 2. Personal home directory paths (/home/<name>, /Users/<name>, C:\Users\<name>).
        if has_home:
            if "/home/" in line_low or "/users/" in line_low:
                for m in HOME_PATH_RE.finditer(line):
                    root_dir, username = m.group(1), m.group(2)
                    if root_dir.lower() == "home" and username.lower() not in ALLOWED_LINUX_USERS:
                        violations.append(
                            Violation(
                                rel,
                                line_no,
                                "personal-home-path",
                                f"personal home path '/{root_dir}/{username}' found; use $HOME or a generic placeholder",
                            )
                        )
                    elif root_dir.lower() == "users" and username.lower() not in ALLOWED_MACOS_USERS:
                        if rel in LEGACY_MACOS_USER_ALLOWLIST and '"metadata_db_path"' in line:
                            continue
                        violations.append(
                            Violation(
                                rel,
                                line_no,
                                "personal-home-path",
                                f"personal macOS path '/{root_dir}/{username}' found; use $HOME or a generic placeholder",
                            )
                        )
            if ":\\users\\" in line_low:
                for m in WIN_HOME_PATH_RE.finditer(line):
                    username = m.group(1)
                    if username.lower() not in ALLOWED_MACOS_USERS:
                        violations.append(
                            Violation(
                                rel,
                                line_no,
                                "personal-home-path",
                                f"personal Windows path '{m.group(0)}' found; use a generic placeholder",
                            )
                        )

        # 3. Local hidden dot-dir worktrees and private project state references.
        if has_dot_wt and "/worktrees/" in line_low and DOT_WORKTREE_PATH_RE.search(line):
            violations.append(
                Violation(
                    rel,
                    line_no,
                    "internal-workspace-path",
                    "local dot-directory worktree path must not appear in this public repository",
                )
            )
        if has_jm_state and ("-state" in line_low or "_state" in line_low):
            for m in JM_STATE_RE.finditer(line):
                if m.group(0).lower() not in ALLOWED_STATE_VOLUME_NAMES:
                    violations.append(
                        Violation(
                            rel,
                            line_no,
                            "internal-workspace-path",
                            f"private state directory/repo reference '{m.group(0)}' must not appear in this public repository",
                        )
                    )

        # 4. Private tailnet (RFC 6598 CGNAT 100.64.0.0/10) and LAN (192.168.0.0/16) host IPs.
        if has_ip and ("100." in line or "192.168." in line):
            for m in IPV4_RE.finditer(line):
                raw_ip, cidr = m.group(1), m.group(2)
                try:
                    addr = ipaddress.IPv4Address(raw_ip)
                except ipaddress.AddressValueError:
                    continue
                if cidr is not None and (addr, cidr) in ALLOWED_SUBNET_CIDRS:
                    continue
                if addr in CGNAT_NET:
                    if is_test and (
                        addr in CGNAT_TEST_BASE_NET
                        or addr in CGNAT_TEST_MAGIC_NET
                        or addr in TAILNET_IP_FIXTURE_ALLOWLIST.get(rel, frozenset())
                    ):
                        continue
                    violations.append(
                        Violation(
                            rel,
                            line_no,
                            "private-tailnet-ip",
                            f"tailnet/CGNAT host IP '{raw_ip}' must not be committed; use 100.64.0.x in tests or RFC 5737 TEST-NET addresses",
                        )
                    )
                elif addr in LAN_192_168_NET:
                    if is_test or addr in LAN_IP_DOC_ALLOWLIST.get(rel, frozenset()):
                        continue
                    violations.append(
                        Violation(
                            rel,
                            line_no,
                            "private-lan-ip",
                            f"private LAN IP '{raw_ip}' outside test/doc allowlist; use RFC 5737 TEST-NET (192.0.2.0/24) or 127.0.0.1",
                        )
                    )

        # 5. Accidental AI attribution trailers/footers in tracked files.
        if has_ai:
            if ("co-authored-" + "by:") in line_low and CO_AUTHORED_LINE_RE.match(line):
                violations.append(
                    Violation(
                        rel,
                        line_no,
                        "ai-attribution-footer",
                        "Co-Authored-By trailer must not appear in tracked files",
                    )
                )
            elif "generated " in line_low and GENERATED_WITH_AI_RE.match(line):
                violations.append(
                    Violation(
                        rel,
                        line_no,
                        "ai-attribution-footer",
                        "AI generator attribution footer must not appear in tracked files",
                    )
                )
            elif "@" in line and AI_NOREPLY_EMAIL_RE.search(line):
                violations.append(
                    Violation(
                        rel,
                        line_no,
                        "ai-attribution-footer",
                        "AI attribution email address must not appear in tracked files",
                    )
                )

    return violations


def tokenize_go(text: str) -> list[GoToken]:
    """Fast C-regex Go lexical scanner preserving comments, strings, numbers, idents, and punctuation."""
    tokens: list[GoToken] = []
    line = 1
    pos = 0
    for m in GO_TOKEN_RE.finditer(text):
        start = m.start()
        if start > pos:
            line += text.count("\n", pos, start)
        kind = m.lastgroup
        assert kind is not None
        tok_text = m.group()
        tokens.append(GoToken(kind, tok_text, line))
        line += tok_text.count("\n")
        pos = m.end()
    return tokens


def _unquote_go_string(raw: str) -> str | None:
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        return raw[1:-1]
    if len(raw) >= 2 and raw[0] == "`" and raw[-1] == "`":
        return raw[1:-1]
    return None


def _split_call_args(code: list[GoToken], open_paren_idx: int) -> list[list[GoToken]]:
    """Split a Go call's top-level argument token lists starting after '('."""
    args: list[list[GoToken]] = []
    cur: list[GoToken] = []
    depth = 1
    j = open_paren_idx + 1
    m = len(code)
    while j < m and depth > 0:
        tok = code[j]
        if tok.kind == "PUNCT" and tok.text in ("(", "[", "{"):
            depth += 1
            cur.append(tok)
        elif tok.kind == "PUNCT" and tok.text in (")", "]", "}"):
            depth -= 1
            if depth == 0:
                if cur:
                    args.append(cur)
                break
            cur.append(tok)
        elif depth == 1 and tok.kind == "PUNCT" and tok.text == ",":
            args.append(cur)
            cur = []
        else:
            cur.append(tok)
        j += 1
    return args


def _is_selector_rhs(code: list[GoToken], idx: int) -> bool:
    return idx > 0 and code[idx - 1].kind == "PUNCT" and code[idx - 1].text == "."


def check_go_static(rel: str, text: str) -> list[Violation]:
    prod = _is_prod_go_file(rel)
    has_tmp_os = "/tmp" in text and (
        "os.WriteFile" in text
        or "os.Create" in text
        or "os.OpenFile" in text
        or "os.Mkdir" in text
    )
    if prod:
        if not (
            "+build" in text
            or "io/ioutil" in text
            or has_tmp_os
            or "context.TODO" in text
            or "http.Get" in text
            or "http.Post" in text
            or "http.Head" in text
            or "http.DefaultClient" in text
            or "InsecureSkipVerify" in text
            or "exec.Command" in text
        ):
            return []
    else:
        if not ("+build" in text or "io/ioutil" in text or has_tmp_os):
            return []

    violations: list[Violation] = []
    tokens = tokenize_go(text)

    # 1. Legacy `// +build` (and `//+build`) directives before `package`.
    for tok in tokens:
        if tok.kind == "IDENT" and tok.text == "package":
            break
        if tok.kind == "COMMENT" and LEGACY_BUILD_TAG_RE.match(tok.text):
            violations.append(
                Violation(
                    rel,
                    tok.line,
                    "go-legacy-build-tag",
                    "legacy '// +build' directive found; use '//go:build' so scripts/tagged-tests.py tracks it",
                )
            )

    code = [t for t in tokens if t.kind != "COMMENT"]
    m = len(code)

    # 2. Deprecated "io/ioutil" import.
    i = 0
    while i < m:
        if code[i].kind == "IDENT" and code[i].text == "import":
            if i + 1 < m and code[i + 1].kind == "PUNCT" and code[i + 1].text == "(":
                j = i + 2
                while j < m and not (code[j].kind == "PUNCT" and code[j].text == ")"):
                    if code[j].kind == "STRING" and _unquote_go_string(code[j].text) == "io/ioutil":
                        violations.append(
                            Violation(
                                rel,
                                code[j].line,
                                "go-deprecated-ioutil",
                                'deprecated "io/ioutil" import; use "io" and "os"',
                            )
                        )
                    j += 1
                i = j
            elif i + 1 < m:
                for k in (i + 1, i + 2):
                    if k < m and code[k].kind == "STRING" and _unquote_go_string(code[k].text) == "io/ioutil":
                        violations.append(
                            Violation(
                                rel,
                                code[k].line,
                                "go-deprecated-ioutil",
                                'deprecated "io/ioutil" import; use "io" and "os"',
                            )
                        )
                        break
        i += 1

    # 3. Token-level Go static anti-patterns.
    hardcoded_tmp_ops = frozenset({"WriteFile", "Create", "OpenFile", "Mkdir", "MkdirAll", "CreateTemp"})
    default_http_syms = frozenset({"Get", "Post", "PostForm", "Head", "DefaultClient"})

    for idx, tok in enumerate(code):
        if tok.kind != "IDENT":
            continue

        # 3a. Direct hardcoded "/tmp" writes in Go (all Go files outside third_party/juicefs).
        if (
            tok.text == "os"
            and not _is_selector_rhs(code, idx)
            and idx + 4 < m
            and code[idx + 1].kind == "PUNCT"
            and code[idx + 1].text == "."
            and code[idx + 2].kind == "IDENT"
            and code[idx + 3].kind == "PUNCT"
            and code[idx + 3].text == "("
            and code[idx + 4].kind == "STRING"
        ):
            op = code[idx + 2].text
            arg = _unquote_go_string(code[idx + 4].text) or ""
            if op in hardcoded_tmp_ops and (arg == "/tmp" or arg.startswith("/tmp/")):
                violations.append(
                    Violation(
                        rel,
                        tok.line,
                        "hardcoded-tmp-write",
                        f"hardcoded '/tmp' path in os.{op}(...); use t.TempDir() in tests or os.TempDir()",
                    )
                )
            elif op == "MkdirTemp" and arg.startswith("/tmp/"):
                # Exact "/tmp" is reserved for short Unix-socket sun_path helpers; subpaths under /tmp/ are forbidden.
                violations.append(
                    Violation(
                        rel,
                        tok.line,
                        "hardcoded-tmp-write",
                        "hardcoded '/tmp/...' subpath in os.MkdirTemp(...); use t.TempDir() or os.TempDir()",
                    )
                )

        if not prod:
            continue

        # 3b. context.TODO() in production Go code.
        if (
            tok.text == "context"
            and not _is_selector_rhs(code, idx)
            and idx + 3 < m
            and code[idx + 1].kind == "PUNCT"
            and code[idx + 1].text == "."
            and code[idx + 2].kind == "IDENT"
            and code[idx + 2].text == "TODO"
            and code[idx + 3].kind == "PUNCT"
            and code[idx + 3].text == "("
        ):
            violations.append(
                Violation(
                    rel,
                    tok.line,
                    "go-context-todo",
                    "context.TODO() in production code; pass a real context",
                )
            )

        # 3c. Bare http.Get/Post/PostForm/Head/DefaultClient (no timeout) in production Go code.
        if (
            tok.text == "http"
            and not _is_selector_rhs(code, idx)
            and idx + 2 < m
            and code[idx + 1].kind == "PUNCT"
            and code[idx + 1].text == "."
            and code[idx + 2].kind == "IDENT"
            and code[idx + 2].text in default_http_syms
        ):
            violations.append(
                Violation(
                    rel,
                    tok.line,
                    "go-default-http-client",
                    f"http.{code[idx + 2].text} uses the unconfigured default client without timeouts; use an explicit *http.Client",
                )
            )

        # 3d. InsecureSkipVerify: true OR cfg.InsecureSkipVerify = true in production Go code.
        if (
            tok.text == "InsecureSkipVerify"
            and idx + 2 < m
            and code[idx + 1].kind == "PUNCT"
            and code[idx + 1].text in (":", "=")
            and code[idx + 2].kind == "IDENT"
            and code[idx + 2].text == "true"
        ):
            violations.append(
                Violation(
                    rel,
                    tok.line,
                    "go-insecure-tls",
                    "InsecureSkipVerify set to true disables TLS certificate verification in production code",
                )
            )

        # 3e. exec.Command / exec.CommandContext invoking a shell with -c (including -e -c, -ceu, zsh, etc.).
        if (
            tok.text == "exec"
            and not _is_selector_rhs(code, idx)
            and idx + 3 < m
            and code[idx + 1].kind == "PUNCT"
            and code[idx + 1].text == "."
            and code[idx + 2].kind == "IDENT"
            and code[idx + 2].text in ("Command", "CommandContext")
            and code[idx + 3].kind == "PUNCT"
            and code[idx + 3].text == "("
        ):
            fn = code[idx + 2].text
            args = _split_call_args(code, idx + 3)
            prog_idx = 1 if fn == "CommandContext" else 0
            if len(args) > prog_idx + 1 and len(args[prog_idx]) == 1 and args[prog_idx][0].kind == "STRING":
                prog = _unquote_go_string(args[prog_idx][0].text) or ""
                if posixpath.basename(prog) in SHELL_NAMES:
                    for arg_toks in args[prog_idx + 1 :]:
                        if len(arg_toks) == 1 and arg_toks[0].kind == "STRING":
                            flag = _unquote_go_string(arg_toks[0].text) or ""
                            if SHELL_C_FLAG_RE.match(flag):
                                violations.append(
                                    Violation(
                                        rel,
                                        tok.line,
                                        "go-unsafe-shell-exec",
                                        f"exec.{fn} invokes '{prog} {flag}' in production code; pass argv directly without shell indirection",
                                    )
                                )
                                break

    return violations


def check_go_mod(rel: str, text: str) -> list[Violation]:
    violations: list[Violation] = []
    in_replace_block = False
    for line_no, raw in enumerate(text.splitlines(), 1):
        line = raw.split("//", 1)[0].strip()
        if not line:
            continue
        if GO_MOD_REPLACE_BLOCK_RE.match(line):
            in_replace_block = True
            continue
        if in_replace_block:
            if line == ")":
                in_replace_block = False
                continue
            target_match = GO_MOD_REPLACE_LINE_RE.search(line)
        elif line.startswith("replace "):
            target_match = GO_MOD_REPLACE_LINE_RE.search(line)
        else:
            continue
        if not target_match:
            continue
        target = target_match.group(1).strip('"')
        if target.startswith(("/", "./", "../")) and target not in ALLOWED_LOCAL_MOD_REPLACES:
            violations.append(
                Violation(
                    rel,
                    line_no,
                    "go-mod-local-replace",
                    f"unexpected local filesystem replace target '{target}' in go.mod",
                )
            )
    return violations


def _iter_yaml_uses(node) -> list[str]:
    found: list[str] = []
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "uses" and isinstance(v, str):
                found.append(v.strip())
            else:
                found.extend(_iter_yaml_uses(v))
    elif isinstance(node, list):
        for item in node:
            found.extend(_iter_yaml_uses(item))
    return found


def _find_line(lines: list[str], needle: str) -> int:
    for idx, line in enumerate(lines, 1):
        if needle in line:
            return idx
    return 0


def check_workflow_file(rel: str, text: str) -> list[Violation]:
    violations: list[Violation] = []
    lines = text.splitlines()

    try:
        import yaml
    except ImportError:
        yaml = None

    if yaml is not None:
        try:
            data = yaml.safe_load(text)
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            line_no = (mark.line + 1) if mark is not None else 0
            return [Violation(rel, line_no, "workflow-invalid-yaml", f"invalid workflow YAML: {exc}")]

        # 1. Walk parsed YAML structure for all `uses:` action refs (handles multiline & flow mappings).
        for ref in _iter_yaml_uses(data):
            if ref.startswith("./") or ref.startswith("docker://"):
                continue
            if "@" not in ref or not FULL_SHA_PIN_RE.search(ref):
                violations.append(
                    Violation(
                        rel,
                        _find_line(lines, ref),
                        "workflow-unpinned-action",
                        f"action '{ref}' is not pinned to a full 40-character commit SHA",
                    )
                )

        # 2. No workflow may re-trigger pull_request runs on `edited` (PR title/body edits).
        if rel.startswith(".github/workflows/") and isinstance(data, dict):
            # PyYAML 1.1 parses bare `on:` as boolean True.
            on_block = data.get("on") if "on" in data else data.get(True)
            if isinstance(on_block, dict):
                for ev in ("pull_request", "pull_request_target"):
                    pr = on_block.get(ev)
                    if isinstance(pr, dict):
                        types = pr.get("types")
                        if isinstance(types, str):
                            types = [types]
                        if isinstance(types, list) and "edited" in types:
                            violations.append(
                                Violation(
                                    rel,
                                    0,
                                    "workflow-pr-edited-trigger",
                                    f"{ev}.types must not include 'edited' (title/body edits must not re-trigger CI)",
                                )
                            )
    else:
        for line_no, line in enumerate(lines, 1):
            m = WORKFLOW_USES_RE.match(line)
            if not m:
                continue
            ref = m.group(1).strip("'\"")
            if ref.startswith("./") or ref.startswith("docker://"):
                continue
            if "@" not in ref or not FULL_SHA_PIN_RE.search(ref):
                violations.append(
                    Violation(
                        rel,
                        line_no,
                        "workflow-unpinned-action",
                        f"action '{ref}' is not pinned to a full 40-character commit SHA",
                    )
                )

    return violations


def check_commit_messages(root: Path, commit_range: str) -> list[Violation]:
    proc = subprocess.run(
        ["git", "log", "--format=%H%x1f%B%x1e", commit_range],
        cwd=root,
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if proc.returncode != 0:
        return [
            Violation(
                "git",
                0,
                "commit-range-error",
                f"failed to inspect commit range '{commit_range}': {proc.stderr.strip()}",
            )
        ]
    violations: list[Violation] = []
    for entry in proc.stdout.split("\x1e"):
        entry = entry.strip()
        if not entry or "\x1f" not in entry:
            continue
        sha, body = entry.split("\x1f", 1)
        short = sha[:12]
        for line_no, line in enumerate(body.splitlines(), 1):
            if CO_AUTHORED_AI_RE.match(line) or GENERATED_WITH_AI_RE.match(line) or AI_NOREPLY_EMAIL_RE.search(line):
                violations.append(
                    Violation(
                        f"commit:{short}",
                        line_no,
                        "ai-attribution-footer",
                        "AI attribution trailer/footer is not allowed in commit messages",
                    )
                )
    return violations


def _resolve_base_revs(root: Path, diff_range: str) -> list[str]:
    """Return base revisions (merge-base and left target ref) to check for pre-existing gofmt drift."""
    revs: list[str] = []
    if "..." in diff_range:
        left, right = diff_range.split("...", 1)
        if left and right:
            mb = subprocess.run(
                ["git", "merge-base", left, right],
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
            )
            if mb.returncode == 0 and mb.stdout.strip():
                revs.append(mb.stdout.strip().splitlines()[0])
        if left and left not in revs:
            revs.append(left)
    elif ".." in diff_range:
        left, _ = diff_range.split("..", 1)
        if left:
            revs.append(left)
    return revs


def _was_unformatted_at_base(root: Path, base_revs: list[str], rel: str) -> bool:
    """Return True if `rel` already existed at any base revision and failed `gofmt -l` there."""
    for base_rev in base_revs:
        show = subprocess.run(
            ["git", "show", f"{base_rev}:{rel}"],
            cwd=root,
            capture_output=True,
            check=False,
        )
        if show.returncode != 0:
            continue
        fmt = subprocess.run(
            ["gofmt", "-l"],
            input=show.stdout,
            capture_output=True,
            check=False,
        )
        if fmt.returncode == 0 and bool(fmt.stdout.strip()):
            return True
    return False


def check_gofmt_range(root: Path, diff_range: str) -> list[Violation]:
    proc = subprocess.run(
        [
            "git",
            "-c",
            "core.quotePath=false",
            "diff",
            "--no-renames",
            "--name-only",
            "--diff-filter=ACMR",
            "-z",
            diff_range,
        ],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        return [
            Violation(
                "git",
                0,
                "gofmt-range-error",
                f"failed to diff '{diff_range}': {proc.stderr.decode('utf-8', errors='replace').strip()}",
            )
        ]
    changed_go = [
        f
        for raw in proc.stdout.split(b"\x00")
        if raw
        for f in [raw.decode("utf-8", errors="surrogateescape")]
        if f.endswith(".go") and not _is_excluded(f) and (root / f).is_file()
    ]
    if not changed_go:
        return []
    fmt = subprocess.run(
        ["gofmt", "-l", *changed_go],
        cwd=root,
        capture_output=True,
        text=True,
        errors="surrogateescape",
        check=False,
    )
    if fmt.returncode != 0:
        return [
            Violation(
                "gofmt",
                0,
                "go-gofmt",
                f"gofmt failed: {fmt.stderr.strip()}",
            )
        ]
    base_revs = _resolve_base_revs(root, diff_range)
    violations: list[Violation] = []
    for raw_path in fmt.stdout.splitlines():
        path = raw_path.strip()
        if not path:
            continue
        if _was_unformatted_at_base(root, base_revs, path):
            continue
        violations.append(
            Violation(
                path,
                0,
                "go-gofmt",
                f"file is not gofmt-formatted (run: gofmt -w {path})",
            )
        )
    return violations


def run_go_vet(root: Path, tags: str) -> list[Violation]:
    cmd = ["go", "vet"]
    if tags:
        cmd.extend(["-tags", tags])
    cmd.append("./...")
    proc = subprocess.run(
        cmd,
        cwd=root,
        capture_output=True,
        text=True,
        errors="replace",
        check=False,
    )
    if proc.returncode == 0:
        return []
    output = (proc.stderr or proc.stdout).strip()
    lines = [l for l in output.splitlines() if l.strip()]
    summary = "\n  ".join(lines[:40])
    if len(lines) > 40:
        summary += f"\n  ... ({len(lines) - 40} more lines)"
    return [Violation("go vet", 0, "go-vet", f"go vet failed:\n  {summary}")]


def scan_repo(
    root: Path,
    explicit_files: list[str] | None = None,
    commit_range: str | None = None,
    gofmt_range: str | None = None,
    only_gofmt: bool = False,
    go_vet: bool = False,
    go_tags: str = DEFAULT_GO_TAGS,
) -> tuple[int, list[Violation]]:
    violations: list[Violation] = []
    scanned = 0

    if not only_gofmt:
        files = list_repo_files(root, explicit_files)
        scanned = len(files)
        for rel in files:
            violations.extend(check_filename(rel))
            path = root / rel
            if path.is_symlink() or not path.is_file():
                continue
            data = path.read_bytes()
            violations.extend(check_binary_header(rel, data[:4096]))
            if b"\x00" in data[:8192]:
                continue
            text = data.decode("utf-8", errors="replace")
            violations.extend(check_text_hygiene(rel, text))
            if rel.endswith(".go"):
                violations.extend(check_go_static(rel, text))
            elif rel == "go.mod":
                violations.extend(check_go_mod(rel, text))
            elif (
                rel.startswith((".github/workflows/", ".github/actions/"))
                and rel.endswith((".yml", ".yaml"))
            ):
                violations.extend(check_workflow_file(rel, text))

        if commit_range:
            violations.extend(check_commit_messages(root, commit_range))

    if gofmt_range:
        violations.extend(check_gofmt_range(root, gofmt_range))

    if go_vet:
        violations.extend(run_go_vet(root, go_tags))

    return scanned, violations


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=ROOT, help="Repository root to scan")
    p.add_argument("--files", nargs="*", help="Explicit relative file paths to scan")
    p.add_argument("--commit-range", help="Git commit range (e.g. BASE..HEAD) for commit-message checks")
    p.add_argument("--gofmt-range", help="Git diff range (e.g. BASE...HEAD) for diff-scoped gofmt check")
    p.add_argument("--only-gofmt", action="store_true", help="Run only --gofmt-range (skip file scan)")
    p.add_argument("--go-vet", action="store_true", help="Also run go vet -tags <go-tags> ./...")
    p.add_argument("--go-tags", default=DEFAULT_GO_TAGS, help="Build tags passed to go vet")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.only_gofmt and not args.gofmt_range:
        print("ERROR: --only-gofmt requires --gofmt-range", file=sys.stderr)
        return 2
    scanned, violations = scan_repo(
        root=args.root.resolve(),
        explicit_files=args.files,
        commit_range=args.commit_range,
        gofmt_range=args.gofmt_range,
        only_gofmt=args.only_gofmt,
        go_vet=args.go_vet,
        go_tags=args.go_tags,
    )
    if violations:
        print(f"ERROR: repo hygiene check failed with {len(violations)} violation(s):", file=sys.stderr)
        for v in violations:
            print(f"  {v.format()}", file=sys.stderr)
        return 1
    parts = []
    if not args.only_gofmt:
        parts.append(f"scanned {scanned} files (excluding third_party/juicefs)")
    if args.commit_range:
        parts.append(f"commit range {args.commit_range}")
    if args.gofmt_range:
        parts.append(f"gofmt range {args.gofmt_range}")
    if args.go_vet:
        parts.append(f"go vet (-tags {args.go_tags})")
    print("OK: repo hygiene passed (" + ", ".join(parts) + ")")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
