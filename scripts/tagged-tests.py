#!/usr/bin/env python3
"""No test waits behind a build tag that CI never sets.

  tagged-tests.py check                              every test runs in CI, or is listed below
  tagged-tests.py run --tags a[,b] [--skip RE] [--only-here] PKG..
                                                     run the tests that need these tags

`check` reads the jobs of .github/workflows. For each Go test file whose build
constraint names a tag of ours, a job on the right system must run every test
in it: with `go test -tags`, with `run`, or with a script that a job starts and
that names both the tag and the test. A Swift file in app/JuiceMount/Tests must
be named by a job, or by a script that a job starts.

`run` finds the tests by the constraint of their files, so a new test needs no
list. A test that skips fails the run: the job is there to run it. With
--only-here it leaves out the files that are built on another system too.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("wired", Path(__file__).with_name("check-fork-tests-wired.py"))
wired = importlib.util.module_from_spec(_spec)
sys.modules["wired"] = wired
_spec.loader.exec_module(wired)

# Only a person can run these. The reason is part of the entry.
BY_HAND = {
    "bridge/consumer_cache_acceptance_test.go": "needs the sources of another program, which is not public",
    "bridge/consumer_contract_acceptance_test.go": "needs the sources of another program, which is not public",
    "bridge/consumer_media_acceptance_test.go": "needs the sources of another program, which is not public",
    "app/JuiceMount/Tests/RecheckSingleFlightProbe.swift": "the change that repairs what it checks also adds it to a job",
    "internal/credstore/keychain_manual_test.go": "asks the login keychain of a person",
}

SYSTEMS = {"linux", "darwin", "windows"}
# Words that Go sets by itself on the runners of CI.
ALWAYS = {"cgo", "amd64", "arm64", "gc", "unix"}
LEFT_OUT = ("third_party/", ".claude/", ".git/")  # third_party has check-fork-tests-wired.py
TEST = re.compile(r"^func\s+((?:Test|Fuzz|Example)\w*)\s*\(", re.MULTILINE)
SCRIPT = re.compile(r"[\w./-]+\.(?:sh|py)\b")


def constraint(text: str) -> str:
    for line in text.splitlines():
        if line.startswith("package "):
            break
        if line.startswith("//go:build "):
            return line[len("//go:build "):].split("//")[0].strip()
    return ""


def holds(expr: str, words: set[str]) -> bool:
    """Whether a file with this constraint is built when these words are set."""
    if not expr:
        return True
    out = []
    for tok in re.findall(r"&&|\|\||[!()]|[\w.]+", expr):
        out.append({"&&": " and ", "||": " or ", "!": " not ", "(": "(", ")": ")"}.get(tok) or str(tok in words))
    return eval("".join(out), {"__builtins__": {}})  # only and, or, not, True, False and brackets


def system_of(path: str) -> str:
    m = re.search(r"_(linux|darwin|windows)_test\.go$", path)
    return m.group(1) if m else ""


def built_on(rel: str, expr: str, tags: set[str], system: str) -> bool:
    return system_of(rel) in ("", system) and holds(expr, ALWAYS | {system} | tags)


def tests_in(path: Path) -> list[str]:
    return [n for n in TEST.findall(path.read_text()) if n != "TestMain"]


def go_test_files(root: Path):
    for path in sorted(root.rglob("*_test.go")):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(LEFT_OUT) and "/testdata/" not in rel:
            yield rel, path


class Run:
    """One way in which CI runs tests."""

    def __init__(self, system, tags, packages, run=None, skip=None, only_here=False):
        self.system, self.tags, self.packages, self.run, self.skip = system, set(tags), packages, run, skip
        self.only_here = only_here

    def builds(self, rel: str, expr: str) -> bool:
        return built_on(rel, expr, self.tags, self.system) and not (
            self.only_here and any(built_on(rel, expr, self.tags, s) for s in SYSTEMS - {self.system}))

    def covers(self, package: str, test: str) -> bool:
        return (any(wired._pkg_matches(p, package) for p in self.packages)
                and (self.run is None or re.search(self.run.split("/")[0], test) is not None)
                and (self.skip is None or "/" in self.skip or re.search(self.skip, test) is None))


def ours(argv: list[str]):
    """The arguments of a `tagged-tests.py run`, or None."""
    for i, tok in enumerate(argv):
        if tok.endswith("tagged-tests.py") and argv[i + 1:i + 2] == ["run"]:
            args = parser().parse_args(argv[i + 1:])
            return args.tags.split(","), [wired._norm_pkg(p) for p in args.packages], args.skip, args.only_here
    return None


def read_script(root: Path, text: str) -> list[Path]:
    return [root / name for name in dict.fromkeys(SCRIPT.findall(text)) if (root / name).is_file()]


def ci_runs(root: Path):
    """The runs of all jobs, the scripts that they start, and the text of their steps."""
    import yaml  # only here: `tagged-tests.py run` works without it

    runs, scripts, steps = [], [], []
    for workflow in sorted((root / ".github/workflows").glob("*.y*ml")):
        for name, job in (yaml.safe_load(workflow.read_text()).get("jobs") or {}).items():
            system = wired._job_os(job.get("runs-on"))
            for step in job.get("steps") or []:
                text = step.get("run")
                if not isinstance(text, str):
                    continue
                folder = wired._norm_pkg(str(step.get("working-directory") or "."))
                steps.append(text)
                parts = [text]
                for script in read_script(root, text):
                    if script.name in ("tagged-tests.py", "test_tagged_tests.py"):
                        continue  # it names what does not run
                    parts.append(script.read_text())
                    scripts.append((system, parts[-1]))
                for part in parts:
                    for argv in wired._split_shell_commands(part):
                        if folder != "." or "-c" in argv:  # -c only builds
                            continue
                        if mine := ours(argv):
                            runs.append(Run(system, mine[0], mine[1], None, mine[2], mine[3]))
                        elif go := wired._parse_go_test_argv(name, system, argv):
                            tags = go.tags | ({"race"} if go.race else set())
                            runs.append(Run(system, tags, go.packages, go.run_pattern, go.skip_pattern))
                # `go test` as a list of words, in a Python program inside the step
                for words in re.findall(r'\["go", "test"[^\]]*\]', text):
                    if go := wired._parse_go_test_argv(name, system, json.loads(words)):
                        runs.append(Run(system, go.tags, go.packages, go.run_pattern, go.skip_pattern))
    return runs, scripts, steps


def check(root: Path, by_hand: dict[str, str]) -> list[str]:
    runs, scripts, steps = ci_runs(root)
    problems, tagged = [], 0
    unused = dict(by_hand)
    for rel, path in go_test_files(root):
        expr = constraint(path.read_text())
        words = set(re.findall(r"[\w.]+", expr))
        own = words - SYSTEMS - ALWAYS
        # A file that is built without any tag of ours runs with the others.
        if not own or any(holds(expr, ALWAYS | {s}) for s in SYSTEMS):
            continue
        tagged += 1
        unused.pop(rel, None)
        if rel in by_hand:
            continue
        package = path.parent.relative_to(root).as_posix()
        fits = [r for r in runs if r.builds(rel, expr)]
        needed = [w for w in sorted(own) if not re.search(r"!\s*" + re.escape(w) + r"\b", expr)]
        for test in tests_in(path):
            if any(r.covers(package, test) for r in fits):
                continue
            if any(built_on(rel, expr, set(needed), s) and
                   all(re.search(rf"\b{re.escape(w)}\b", text) for w in needed + [test]) for s, text in scripts):
                continue
            problems.append(f"{rel}: no job runs {test} (//go:build {expr})")
    for path in sorted((root / "app/JuiceMount/Tests").glob("*.swift")):
        rel = path.relative_to(root).as_posix()
        unused.pop(rel, None)
        if rel not in by_hand and not any(re.search(rf"\b{re.escape(path.stem)}\b", text) for text in steps + [t for _, t in scripts]):
            problems.append(f"{rel}: no job names it")
    problems += [f"{rel}: listed as by hand, but it is gone or needs no tag" for rel in sorted(unused)]
    if not problems:
        print(f"OK: {tagged} test files with a tag of their own; {len(by_hand)} files only by hand")
    return problems


def run(root: Path, tags: list[str], packages: list[str], skip: str | None, only_here: bool) -> int:
    system = "darwin" if sys.platform == "darwin" else "linux"
    here = Run(system, tags, packages, only_here=only_here)
    status = 0
    for package in packages:
        folder = root / package
        wanted = []
        for path in sorted(folder.glob("*_test.go")):
            expr = constraint(path.read_text())
            # The files that these tags add to the ordinary tests.
            if here.builds(path.name, expr) and not built_on(path.name, expr, set(), system):
                wanted += [t for t in tests_in(path) if not (skip and re.search(skip, t))]
        if not wanted:
            print(f"{package}: no test needs {','.join(tags)}", file=sys.stderr)
            status = 1
            continue
        command = ["go", "test", "-count=1", "-timeout=20m", "-json", f"-tags={','.join(tags)}",
                   f"-run=^({'|'.join(wanted)})$", "./" + package]
        done = subprocess.Popen(command, cwd=root, stdout=subprocess.PIPE, text=True, errors="replace")
        said, result, took = {}, {}, {}
        for line in done.stdout:
            try:
                e = json.loads(line)
            except ValueError:
                print(line, end="")
                continue
            name = e.get("Test", "").split("/")[0]
            if e.get("Action") in ("output", "build-output"):
                said.setdefault(name, []).append(e.get("Output", ""))
            elif e.get("Action") in ("pass", "fail", "skip") and e.get("Test") and "/" not in e["Test"]:
                result[name], took[name] = e["Action"], e.get("Elapsed", 0)
        code = done.wait()
        bad = [t for t in wanted if result.get(t) != "pass"]
        for t in bad:
            print("".join(said.get(t, [])[-2000:]), end="")
            print(f"{package}: {t}: {result.get(t, 'did not run')}")
        if code:  # also what the compiler said
            print("".join(said.get("", [])[-60:]), end="")
        slow = sorted(took, key=took.get, reverse=True)[:5]
        print(f"{package}: {len(wanted) - len(bad)} of {len(wanted)} tests passed; slowest: "
              + ", ".join(f"{t} {took[t]:.0f} s" for t in slow), flush=True)
        if code or bad:
            status = 1
    return status


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("check")
    r = sub.add_parser("run")
    r.add_argument("--tags", required=True)
    r.add_argument("--skip")
    r.add_argument("--only-here", action="store_true")
    r.add_argument("packages", nargs="+")
    return p


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "run":
        return run(ROOT, args.tags.split(","), [wired._norm_pkg(p) for p in args.packages], args.skip, args.only_here)
    problems = check(ROOT, BY_HAND)
    for line in problems:
        print("ERROR: " + line, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
