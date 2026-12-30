#!/usr/bin/env python3
"""Checks of the test's own judgement: python3 two_macs_test.py"""
import contextlib
import hashlib
import io
import json
import os
import socket
import tempfile
import threading
import types
import unittest

from agent import BLOCK, Agent, content, verify
from drive import Peer, Run, followed, judge, known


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


    def test_a_copy_must_follow_the_renamed_folder(self):
        def at(files):
            f = followed(files, "in", "out", 2)
            return f["at_the_old_name"], f["at_the_new_name"]
        one = ["1", 1, None]
        self.assertEqual(at({"out/": None, "out/a": one, "out/b": one}), (0, 2))
        self.assertEqual(at({"in/": None, "in/b": one, "out/": None, "out/a": one}), (2, 1))
        self.assertEqual(at({"in/": None, "out/": None, "out/a": one, "out/b": one}), (1, 2))  # an empty folder counts
        self.assertEqual(at({"inside/": None, "out/": None, "out/a": one, "out/b": one}), (0, 2))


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


class WholeRun(unittest.TestCase):
    def test_random_run_on_a_plain_folder(self):
        """All three agents in one folder of this disk: nothing can go wrong but the test itself."""
        with tempfile.TemporaryDirectory() as top, socket.create_server(("127.0.0.1", 0)) as s:
            root, out = os.path.join(top, "root"), os.path.join(top, "out")
            os.mkdir(root)
            os.mkdir(out)
            peers = {}
            for name in ("a", "b", "server"):
                threading.Thread(target=Agent(name, root).serve, args=("127.0.0.1", s.getsockname()[1], "word"), daemon=True).start()
                conn, _ = s.accept()
                stream = conn.makefile("rb")
                self.assertEqual(json.loads(stream.readline()), {"hello": name, "token": "word"})
                peers[name] = Peer(name, conn, stream)
            o = types.SimpleNamespace(out=out, only="new,rename,swap", skip="", not_inside="", link=None, cuts=False, seed=7, minutes=0.1, settle=20, inplace=False, files=8)
            run = Run(peers, o)
            with contextlib.redirect_stdout(io.StringIO()):
                run.case_mix()
            self.assertEqual([(r["damaged"] if "damaged" in r else 0, r["refused_with_server"]) for r in run.rows], [(0, 0)], run.rows)
            self.assertGreater(run.rows[0]["saves"], 24)
            for p in peers.values():
                p.conn.shutdown(socket.SHUT_RDWR)
                p.conn.close()
            run.log.close()


class Save(unittest.TestCase):
    def test_a_shorter_save_leaves_nothing_of_the_old_version(self):
        with tempfile.TemporaryDirectory() as root:
            a = Agent("a", root)
            for sid, how, size in (("1", "new", 100000), ("2", "inplace", 9000), ("3", "cp", 5000)):
                a.op_save({"path": "f", "id": sid, "how": how, "size": size})
                with open(os.path.join(root, "f"), "rb") as f:
                    self.assertEqual(verify(f.read()), {"id": sid, "parent": None, "size": size})


class MineTagCleanup(unittest.TestCase):
    def test_tag_sidecar_unlink_skipped_on_darwin_and_kept_on_linux(self):
        for system, want_sidecar_unlink in (("Darwin host 24.0.0", False), ("Linux host 6.8.0", True)):
            with tempfile.TemporaryDirectory() as out:
                started_ops = []

                class StubPeer:
                    def __init__(self, name, info=None):
                        self.name, self.info, self.offset = name, info or {}, 0.0

                    def run(self, *ops, **kwargs):
                        return [{"files": {}, "errors": {}}] * len(ops)

                    def start(self, *ops, **kwargs):
                        started_ops.append(ops)
                        ev = threading.Event()
                        ev.set()
                        return self, {"done": ev, "answer": {"results": [{}] * len(ops)}}, ops

                peers = {
                    "a": StubPeer("a"),
                    "b": StubPeer("b", {"system": system}),
                    "server": StubPeer("server"),
                }
                o = types.SimpleNamespace(out=out, files=7, seed=1, pace=0.0, settle=1)
                run = Run(peers, o)
                run.folder = lambda name: "run/" + name
                run.everywhere = lambda *args, **kwargs: None
                run.settle = lambda folder: {"files": {}, "settled_s": 0.0, "after_the_server_s": 0.0}
                with contextlib.redirect_stdout(io.StringIO()):
                    run.case_mine()
                run.log.close()
                tag_jobs = [ops for ops in started_ops if ops and ops[0].get("op") == "tag"]
                self.assertEqual(len(tag_jobs), 1, system)
                unlinks = [op["path"] for op in tag_jobs[0] if op["op"] == "unlink"]
                self.assertEqual(any("/._tag" in p for p in unlinks), want_sidecar_unlink, (system, unlinks))
                self.assertTrue(run.rows[0]["ok"], (system, run.rows))


if __name__ == "__main__":
    unittest.main()
