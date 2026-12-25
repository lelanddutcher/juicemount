#!/usr/bin/env python3
"""The app's main thread never asks the volume anything.

A volume whose background service stands still does not answer. A call of the main
thread that waits for it stops the menu, and the person cannot even stop JuiceMount.
Some calls do not look as if they asked: URL(fileURLWithPath:) without isDirectory:
looks whether the path is a folder.

This check knows every call in the app that can touch a file. Each one is either
gone (Core/VolumePath.swift makes names and URLs from text), or listed below with
the reason why it may stay. A new call, and one that goes, changes a number here.
"""
import pathlib
import re
import sys

NO_FLAG = "without isDirectory:"
CALLS = {
    "URL(fileURLWithPath:": NO_FLAG,
    ".appendingPathComponent(": NO_FLAG,
    ".resourceValues(": "", ".checkResourceIsReachable(": "",
    ".standardizedFileURL": "", ".resolvingSymlinksInPath(": "", ".standardizingPath": "",
    ".icon(forFile": "", ".activateFileViewerSelecting(": "", "NSWorkspace.shared.open(": "",
    # A panel looks at every volume of the Mac as soon as it is made.
    "NSOpenPanel(": "", "NSSavePanel(": "", ".directoryURL =": "",
    ".fileExists(": "", ".contentsOfDirectory(": "", ".enumerator(": "",
    ".attributesOfItem(": "", ".attributesOfFileSystem(": "",
    ".isReadableFile(": "", ".isWritableFile(": "", ".isExecutableFile(": "",
    "Data(contentsOf:": "", "String(contentsOf": "", "NSImage(contentsOf": "", "FileHandle(for": "",
}

OWN = "files of the app itself, in its bundle, the home folder or its own test folder"
OFF = "not on the main thread"
SYSTEM = "opens a page of System Settings"

ALLOWED = {
    "Core/AgentAccess.swift": (OWN + ", and the text of a settings path", {
        ".appendingPathComponent(": 1, ".isExecutableFile(": 1, ".standardizingPath": 1}),
    "Core/AppIsolation.swift": (OWN, {
        "URL(fileURLWithPath:": 5, ".appendingPathComponent(": 1, ".attributesOfItem(": 1,
        ".resolvingSymlinksInPath(": 3, ".standardizedFileURL": 2, "String(contentsOf": 1}),
    "Core/DiagnosticsExporter.swift": (OWN + ". It runs off the main thread, also for the place where the person saves it", {
        "URL(fileURLWithPath:": 3, ".appendingPathComponent(": 16, ".fileExists(": 4,
        ".isExecutableFile(": 1, "FileHandle(for": 1}),
    "Core/FinderService.swift": (OFF, {".resourceValues(": 1}),
    "Core/PermissionProbes.swift": (SYSTEM, {"NSWorkspace.shared.open(": 1}),
    "Core/Preferences.swift": (OWN, {
        "URL(fileURLWithPath:": 2, ".appendingPathComponent(": 2, ".fileExists(": 2}),
    "Core/RedisCredentialStore.swift": (OWN, {".appendingPathComponent(": 1, ".isExecutableFile(": 1}),
    "Core/SearchNavigation.swift": (OFF, {".resourceValues(": 1, ".contentsOfDirectory(": 1}),
    "Core/ServingService.swift": (OWN, {".resourceValues(": 1, ".standardizedFileURL": 1}),
    "Core/VolumeHolders.swift": (OWN, {".resolvingSymlinksInPath(": 1}),
    "Core/VolumePath.swift": (OFF, {"NSWorkspace.shared.open(": 1, ".activateFileViewerSelecting(": 1}),
    "UI/DiagnosticsExport.swift": ("a panel that starts on the desktop (FilePanels)", {".directoryURL =": 1}),
    "UI/FilePanels.swift": ("made after the volume has answered", {"NSOpenPanel(": 1, "NSSavePanel(": 1}),
    "UI/MenuBarController.swift": (OWN, {".appendingPathComponent(": 1, "Data(contentsOf:": 1}),
    "UI/MenuPopoverView.swift": (
        "the free space of the start disk, off the main thread; a page of System Settings; the panel to pin "
        "a folder (FilePanels)", {
            ".resourceValues(": 1, "NSWorkspace.shared.open(": 1, ".directoryURL =": 1}),
    "UI/OnboardingWindowView.swift": (OWN, {
        "URL(fileURLWithPath:": 2, ".appendingPathComponent(": 1, ".fileExists(": 1, ".isExecutableFile(": 1}),
    "UI/PreferencesWindowView.swift": ("a panel that starts in /Volumes (FilePanels)", {".directoryURL =": 1}),
    "UI/RemediationAlert.swift": ("a folder in the home folder", {"NSWorkspace.shared.open(": 1}),
}


def calls(source):
    """(call, line) of every call in CALLS, without comments."""
    code = re.sub(r"//[^\n]*", "", re.sub(r'"(?:[^"\\\n]|\\[^(])*"', '""', source))
    for call, kind in CALLS.items():
        start = code.find(call)
        while start >= 0:
            if kind != NO_FLAG or "isDirectory:" not in arguments(code, start):
                yield call, code.count("\n", 0, start) + 1
            start = code.find(call, start + 1)


def arguments(code, start):
    depth, begin = 0, code.index("(", start)
    for i in range(begin, len(code)):
        depth += {"(": 1, ")": -1}.get(code[i], 0)
        if depth == 0:
            return code[begin:i]
    return code[begin:]


def check(sources, allowed):
    """sources: name -> text. The list of what is wrong."""
    wrong = []
    for name, text in sorted(sources.items()):
        found = {}
        for call, line in calls(text):
            found.setdefault(call, []).append(line)
        want = allowed.get(name, ("", {}))[1]
        for call in sorted(set(found) | set(want)):
            lines = found.get(call, [])
            if len(lines) != want.get(call, 0):
                wrong.append(f"{name}: {call} {CALLS[call]} {len(lines)} times (lines {lines}), listed {want.get(call, 0)}")
    return wrong + [f"{name}: listed, but not there" for name in sorted(set(allowed) - set(sources))]


if __name__ == "__main__":
    root = pathlib.Path(__file__).resolve().parent.parent / "app/JuiceMount/Sources/JuiceMount"
    wrong = check({str(p.relative_to(root)): p.read_text() for p in root.rglob("*.swift")}, ALLOWED)
    if wrong:
        print("A call that can touch the volume. Use Core/VolumePath.swift, or say here why it may stay:")
        print("\n".join("  " + w for w in wrong))
        sys.exit(1)
    print("no unlisted call can touch the volume")
