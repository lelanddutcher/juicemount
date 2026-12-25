#!/usr/bin/env python3
"""check-volume-paths.py finds the calls that made the menu hang."""
import importlib.util
import pathlib
import unittest

spec = importlib.util.spec_from_file_location("paths", pathlib.Path(__file__).with_name("check-volume-paths.py"))
paths = importlib.util.module_from_spec(spec)
spec.loader.exec_module(paths)


class CheckTest(unittest.TestCase):
    def wrong(self, text, allowed=None):
        return paths.check({"UI/Menu.swift": text}, allowed or {})

    def test_refused(self):
        for line in (
            "Text(URL(fileURLWithPath: root.Root).lastPathComponent)",
            '.help("Un-pin \\(URL(fileURLWithPath: root.Root).lastPathComponent)")',
            "URL(\n  fileURLWithPath: a)".replace("\n  ", ""),
            "let u = volume.appendingPathComponent(name)",
            "NSWorkspace.shared.icon(forFile: path)",
            "NSWorkspace.shared.open(url)",
            "try? url.resourceValues(forKeys: keys)",
            "url.standardizedFileURL == other",
            "url.resolvingSymlinksInPath()",
            "FileManager.default.fileExists(atPath: path)",
            "let panel = NSOpenPanel()",
            "let panel = NSSavePanel()",
        ):
            self.assertEqual(len(self.wrong(line)), 1, line)

    def test_accepted(self):
        for line in (
            "VolumePath.name(root.Root)",
            "URL(fileURLWithPath: f(a, b(c)), isDirectory: true)",
            'root.appendingPathComponent("x", isDirectory: true)',
            "// URL(fileURLWithPath: path) asks the volume",
            '"URL(fileURLWithPath: path)"',
        ):
            self.assertEqual(self.wrong(line), [], line)

    def test_the_list_must_be_exact(self):
        allowed = {"UI/Menu.swift": ("why", {"NSWorkspace.shared.open(": 1})}
        call = "NSWorkspace.shared.open(url)\n"
        self.assertEqual(self.wrong(call, allowed), [])
        self.assertEqual(len(self.wrong(call * 2, allowed)), 1)
        self.assertEqual(len(self.wrong("", allowed)), 1)
        self.assertEqual(len(self.wrong(call, {**allowed, "UI/Gone.swift": ("why", {})})), 1)


if __name__ == "__main__":
    unittest.main()
