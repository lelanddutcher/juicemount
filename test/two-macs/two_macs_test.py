#!/usr/bin/env python3
"""Checks of the test's own judgement: python3 two_macs_test.py"""
import hashlib
import os
import tempfile
import unittest

from agent import BLOCK, Agent, content, verify
from drive import judge, known


def save(sid, parent=None, path="f", ok=True):
    return {"id": sid, "parent": parent, "path": path, "mac": "a", "how": "cp", "ok": ok}


class Judge(unittest.TestCase):
    def found(self, saves, files):
        j = judge(saves, {p: [i, 1, None] for p, i in files.items()})
        return [s["id"] for s in j["lost"]], [o["id"] for o in j["old_version_shown"]], j["copies_beside"]

    def test_a_later_save_of_a_reader_replaces(self):
        self.assertEqual(self.found([save("1"), save("2", "1")], {"f": "2"}), ([], [], 0))

    def test_two_saves_of_the_same_version_must_both_be_there(self):
        both = [save("1"), save("2", "1"), save("3", "1")]
        self.assertEqual(self.found(both, {"f": "3"}), (["2"], [], 0))
        self.assertEqual(self.found(both, {"f": "3", "f (conflict)": "2"}), ([], [], 1))

    def test_an_old_version_came_back(self):
        self.assertEqual(self.found([save("1"), save("2", "1")], {"f": "1", "x": "2"}), ([], ["1"], 1))

    def test_a_save_that_hung_says_its_parent_in_the_file(self):
        hung = dict(save("2", None, ok=False), hang=True)
        self.assertEqual(judge([save("1"), hung], {"f": ["2", 1, None, "1"]})["lost"], [])

    def test_a_refused_save(self):
        refused = [save("1"), save("2", "1", ok=False)]
        self.assertEqual(self.found(refused, {"f": "1"}), ([], [], 0))  # the version before is still there
        self.assertEqual(self.found(refused, {"f": "2"}), ([], [], 0))  # or it was made after all
        self.assertEqual(self.found(refused, {}), (["1"], [], 0))  # but not neither


class Verify(unittest.TestCase):
    def test_whole_and_broken_files(self):
        one, two = content("1", None, 3 * BLOCK + 10), content("2", "1", 3 * BLOCK + 10)
        self.assertEqual(verify(two), {"id": "2", "parent": "1", "size": len(two)})
        self.assertEqual(verify(one[:BLOCK] + two[BLOCK:])["bad"], "a mix of saves")
        self.assertIn("bytes of a save of", verify(one[:2 * BLOCK])["bad"])
        self.assertIn("zeros", verify(one[:BLOCK] + bytes(BLOCK) + one[2 * BLOCK:])["bad"])
        self.assertIn("wrong bytes", verify(one[:BLOCK] + one[2 * BLOCK:3 * BLOCK] + one[2 * BLOCK:])["bad"])
        self.assertEqual(verify(b"")["bad"], "empty")


class Fence(unittest.TestCase):
    def test_nothing_outside_the_test_folder(self):
        with tempfile.TemporaryDirectory() as top:
            root = os.path.join(top, "root")
            os.mkdir(root)
            agent = Agent("a", root)
            for how in ("new", "cp", "bincp", "rename"):
                for bad in ({"path": "../x", "id": "1"}, {"path": "/x", "id": "1"}, {"path": "x", "id": "../../x"}, {"path": "x", "id": "a/b"}, {"path": "x", "id": ".."}, {"path": "x", "id": ""}, {"path": "x", "id": "1\n"}):
                    r = agent.do([dict(bad, op="save", how=how, size=10)])[0]
                    self.assertIn("err", r, (how, bad))
                self.assertNotIn("err", agent.do([{"op": "save", "path": how, "id": "a1.2-3", "how": how, "size": 10}])[0])
            self.assertEqual(sorted(os.listdir(top)), ["root"])
            self.assertEqual(sorted(os.listdir(root)), ["bincp", "cp", "new", "rename"])
            os.rmdir(agent.temp)


class Token(unittest.TestCase):
    def test_word_or_its_hash(self):
        tokens = ["red", "sha256:" + hashlib.sha256(b"blue").hexdigest()]
        for word, ok in (("red", True), ("blue", True), ("green", False), ("", False), (None, False), (tokens[1], False)):
            self.assertEqual(known(word, tokens), ok, word)


if __name__ == "__main__":
    unittest.main()
