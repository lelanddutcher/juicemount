#!/usr/bin/env python3
"""Verify every local and patched fork test in third_party/juicefs/SOURCE.json is wired in CI."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import posixpath
import re
import shlex
import sys

TEST_FUNC_RE = re.compile(
    r"^func\s+(Test[A-Za-z0-9_]*)\s*\(\s*[A-Za-z0-9_]+\s+\*testing\.T\s*\)",
    re.MULTILINE,
)
NEGATED_TAG_RE = re.compile(r"^!([A-Za-z0-9_]+)$")
PUNCT_CHARS = set(";&|()")
PUNCT_SPLIT_RE = re.compile(r"&&|\|\||[;&|()]")
GO_TEST_VALUE_FLAGS = frozenset({
    "-asmflags", "-bench", "-benchtime", "-blockprofile", "-blockprofilerate",
    "-C", "-compiler", "-count", "-covermode", "-coverpkg", "-coverprofile",
    "-cpu", "-cpuprofile", "-exec", "-fuzz", "-fuzzminimizetime", "-fuzztime",
    "-gcflags", "-gccgoflags", "-installsuffix", "-ldflags", "-list",
    "-memprofile", "-memprofilerate", "-mod", "-modfile", "-mutexprofile",
    "-mutexprofilefraction", "-o", "-outputdir", "-overlay", "-p", "-parallel",
    "-pgo", "-pkgdir", "-run", "-shuffle", "-skip", "-tags", "-timeout",
    "-trace", "-vet",
})


@dataclass(frozen=True)
class LocalTest:
    file: str
    package: str
    name: str
    os: str
    excluded_if_tags: frozenset[str]


@dataclass(frozen=True)
class GoTestInvocation:
    job: str
    job_os: str
    packages: tuple[str, ...]
    run_pattern: str | None
    skip_pattern: str | None
    tags: frozenset[str]
    race: bool


def _norm_pkg(pkg: str) -> str:
    pkg = pkg.strip()
    if pkg in ("", ".", "./"):
        return "."
    return pkg[2:].rstrip("/") or "." if pkg.startswith("./") else pkg.rstrip("/") or "."


def _resolve_cd(cwd: str, target: str) -> str:
    if target.startswith("/"):
        return posixpath.normpath(target)
    joined = target if cwd == "." else f"{cwd}/{target}"
    return _norm_pkg(posixpath.normpath(joined))


def _parse_build_constraints(rel_path: str, text: str) -> tuple[str, frozenset[str]]:
    excluded: set[str] = set()
    darwin_required = False
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("package "):
            break
        if not s.startswith("//go:build "):
            continue
        expr = s[len("//go:build "):].strip()
        if "||" not in expr:
            for clause in expr.split("&&"):
                atom = clause.strip().strip("()").strip()
                if m := NEGATED_TAG_RE.match(atom):
                    excluded.add(m.group(1))
                elif atom == "darwin":
                    darwin_required = True
    target_os = "darwin" if Path(rel_path).name.endswith("_darwin_test.go") or darwin_required else "linux"
    return target_os, frozenset(excluded)


def _discover_patched_tests(sdk_dir: Path, manifest: dict) -> list[tuple[str, str]]:
    """Find fork test functions added by patches in manifest['patches']."""
    added_by_file: dict[str, set[str]] = {}
    removed_by_file: dict[str, set[str]] = {}
    for patch_rel in sorted((manifest.get("patches") or {}).keys()):
        cur_file: str | None = None
        for line in (sdk_dir / patch_rel).read_text().splitlines():
            if line.startswith("+++ b/"):
                cur_file = line[len("+++ b/"):]
            elif line.startswith("--- "):
                continue
            elif cur_file and cur_file.endswith("_test.go") and line[:1] in ("+", "-"):
                if m := TEST_FUNC_RE.match(line[1:]):
                    bucket = added_by_file if line[0] == "+" else removed_by_file
                    bucket.setdefault(cur_file, set()).add(m.group(1))
    results: list[tuple[str, str]] = []
    for rel in sorted(added_by_file):
        for fn in sorted(added_by_file[rel] - removed_by_file.get(rel, set())):
            results.append((rel, fn))
    return results


def discover_local_tests(sdk_dir: Path) -> list[LocalTest]:
    manifest = json.loads((sdk_dir / "SOURCE.json").read_text())
    tests: list[LocalTest] = []
    seen: set[tuple[str, str]] = set()
    for rel in sorted(manifest.get("local_files") or {}):
        if not rel.endswith("_test.go"):
            continue
        text = (sdk_dir / rel).read_text()
        target_os, excluded = _parse_build_constraints(rel, text)
        pkg = _norm_pkg(Path(rel).parent.as_posix())
        for fn in TEST_FUNC_RE.findall(text):
            if (rel, fn) not in seen:
                seen.add((rel, fn))
                tests.append(LocalTest(rel, pkg, fn, target_os, excluded))
    for rel, fn in _discover_patched_tests(sdk_dir, manifest):
        if (rel, fn) in seen:
            continue
        path = sdk_dir / rel
        if not path.is_file():
            continue
        text = path.read_text()
        if fn not in TEST_FUNC_RE.findall(text):
            continue
        target_os, excluded = _parse_build_constraints(rel, text)
        pkg = _norm_pkg(Path(rel).parent.as_posix())
        seen.add((rel, fn))
        tests.append(LocalTest(rel, pkg, fn, target_os, excluded))
    return tests


def _job_os(runs_on) -> str:
    value = str(runs_on or "").lower()
    if value.startswith("macos"):
        return "darwin"
    return "linux" if value.startswith(("ubuntu", "linux")) else value


def _split_shell_commands(script: str) -> list[list[str]]:
    joined = re.sub(r"\\\r?\n", " ", script)
    commands: list[list[str]] = []
    for raw_line in joined.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            lx = shlex.shlex(line, posix=True, punctuation_chars=";&|()")
            lx.whitespace_split = True
            lx.commenters = "#"
            tokens = list(lx)
        except ValueError:
            continue
        cur: list[str] = []
        for tok in tokens:
            if tok and set(tok) <= PUNCT_CHARS:
                for op in PUNCT_SPLIT_RE.findall(tok):
                    if cur:
                        commands.append(cur)
                        cur = []
                    if op in ("(", ")"):
                        commands.append([op])
            else:
                cur.append(tok)
        if cur:
            commands.append(cur)
    return commands


def _parse_go_test_argv(job: str, job_os: str, argv: list[str]) -> GoTestInvocation | None:
    idx = 0
    while idx < len(argv) and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", argv[idx]):
        idx += 1
    if idx + 1 >= len(argv) or argv[idx] != "go" or argv[idx + 1] != "test":
        return None
    args = argv[idx + 2:]
    run_pat = skip_pat = None
    tags: set[str] = set()
    race = False
    packages: list[str] = []
    i, end_flags = 0, False
    while i < len(args):
        tok = args[i]
        if end_flags or not tok.startswith("-"):
            packages.append(_norm_pkg(tok))
        elif tok == "--":
            end_flags = True
        else:
            flag = "-" + tok.lstrip("-")
            val = None
            if "=" in flag:
                flag, val = flag.split("=", 1)
            elif flag in GO_TEST_VALUE_FLAGS and i + 1 < len(args):
                i += 1
                val = args[i]
            if flag == "-race":
                race = True
            elif flag == "-run" and val is not None:
                run_pat = val
            elif flag == "-skip" and val is not None:
                skip_pat = val
            elif flag == "-tags" and val is not None:
                tags.update(t for t in re.split(r"[,\s]+", val.strip()) if t)
        i += 1
    return GoTestInvocation(
        job, job_os, tuple(packages or ["."]), run_pat, skip_pat, frozenset(tags), race,
    )


def parse_ci_go_tests(ci_path: Path, sdk_rel: str = "third_party/juicefs") -> list[GoTestInvocation]:
    import yaml  # only here: `tagged-tests.py run` works without it

    workflow = yaml.safe_load(ci_path.read_text())
    if not isinstance(workflow, dict):
        raise ValueError("workflow YAML did not parse as a mapping")
    invocations: list[GoTestInvocation] = []
    norm_sdk = _norm_pkg(sdk_rel)
    for job_name, job in (workflow.get("jobs") or {}).items():
        if not isinstance(job, dict):
            continue
        job_os = _job_os(job.get("runs-on"))
        for step in job.get("steps") or []:
            if not isinstance(step, dict):
                continue
            run_script = step.get("run")
            if not isinstance(run_script, str) or "go test" not in run_script:
                continue
            step_cwd = _norm_pkg(str(step.get("working-directory") or "."))
            if step_cwd != norm_sdk and norm_sdk not in run_script:
                continue
            cwd, stack = step_cwd, []
            for argv in _split_shell_commands(run_script):
                if argv == ["("]:
                    stack.append(cwd)
                elif argv == [")"]:
                    cwd = stack.pop() if stack else cwd
                elif argv[0] == "cd" and len(argv) >= 2:
                    cwd = _resolve_cd(cwd, argv[1])
                elif cwd == norm_sdk:
                    if inv := _parse_go_test_argv(job_name, job_os, argv):
                        invocations.append(inv)
    return invocations


def _pkg_matches(pattern: str, package: str) -> bool:
    if pattern == "...":
        return True
    if pattern.endswith("/..."):
        prefix = pattern[:-4]
        return package == prefix or package.startswith(prefix + "/")
    return pattern == package


def invocation_covers(inv: GoTestInvocation, test: LocalTest) -> bool:
    if inv.job_os != test.os or (test.excluded_if_tags & inv.tags):
        return False
    if not any(_pkg_matches(p, test.package) for p in inv.packages):
        return False
    if inv.run_pattern is not None and re.search(inv.run_pattern.split("/", 1)[0], test.name) is None:
        return False
    if inv.skip_pattern is not None and "/" not in inv.skip_pattern and re.search(inv.skip_pattern, test.name):
        return False
    return True


def verify_wired(sdk_dir: Path, ci_path: Path) -> tuple[list[LocalTest], list[LocalTest], int]:
    tests = discover_local_tests(sdk_dir)
    invocations = parse_ci_go_tests(ci_path)
    uncovered: list[LocalTest] = []
    race_covered = 0
    for test in tests:
        matches = [inv for inv in invocations if invocation_covers(inv, test)]
        if not matches:
            uncovered.append(test)
        elif any(inv.race for inv in matches):
            race_covered += 1
    return tests, uncovered, race_covered


def main(argv: list[str] | None = None) -> int:
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk-dir", type=Path, default=root / "third_party/juicefs")
    parser.add_argument("--ci", type=Path, default=root / ".github/workflows/ci.yml")
    args = parser.parse_args(argv)
    tests, uncovered, race_covered = verify_wired(args.sdk_dir, args.ci)
    if uncovered:
        print(f"ERROR: {len(uncovered)} of {len(tests)} fork tests in {args.sdk_dir} are not wired in {args.ci}:", file=sys.stderr)
        for t in uncovered:
            print(f"  - {t.file}: {t.name} (pkg=./{t.package}, os={t.os})", file=sys.stderr)
        return 1
    linux_n = sum(1 for t in tests if t.os == "linux")
    darwin_n = sum(1 for t in tests if t.os == "darwin")
    print(f"OK: verified {len(tests)} fork tests ({linux_n} linux, {darwin_n} darwin; {race_covered} with -race) are wired in {args.ci.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
