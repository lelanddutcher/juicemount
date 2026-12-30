#!/usr/bin/env python3
"""drive.py: two Macs, one volume. No version of a file may vanish.

    drive.py --listen HOST:PORT --token FILE --out DIR [--link 'CMD MAC STATE'] CASE...

It waits for three agents (agent.py): "a" and "b", the two clients, and
"server", a plain JuiceFS mount near the server, which tells what the server
holds. Then it runs the cases one after another:

  see      how long until the other Mac shows a save, a delete, a rename
  fresh    one saves; the other opens the file 0.1, 1 and 5 s after the save
           is on the server: how long until the first read with the new bytes
  many     one copies --files files into a folder; the other opens them one
           after the other: the seconds for each file
  reads    both save and read the same files at random; every read must show
           one whole version that existed
  alone    one reads --files files twice while nobody changes anything: the
           requests that reach the server
  same     both save the same files at the same moment
  open     one has a file open; the other replaces, moves or deletes it
  folder   one copies files into a folder that the other renames or empties
  offline  one works without a link, the other goes on, the link returns
  far      as see and same, with one Mac far away, and a folder of 5,000 files
  users    one changes things that belong to the other's user or to user 0;
           and a read-only file stays as it is
  mix      both work at random on the same files for --minutes

The rule for saves: every save that ended without an error must be on the server
at the end, under its own name or as a conflict copy, unless a later save was
made by somebody who had read it. --link is a command that gets two more words,
the Mac (a or b) and near, far or cut.
"""
import argparse
import collections
import errno
import hashlib
import itertools
import json
import os
import random
import shlex
import socket
import statistics
import subprocess
import sys
import threading
import time

now = time.monotonic
MACS = ("a", "b")
INSIDE = ("inplace", "cp", "bincp")  # ways that write into the file on the server


class Peer:
    """One agent. run() gives its results with times on the driver's clock."""

    def __init__(self, name, conn, stream):
        self.name, self.conn, self.stream = name, conn, stream
        self.lock, self.jobs, self.count, self.offset, self.info = threading.Lock(), {}, 0, 0.0, {}
        threading.Thread(target=self.listen, daemon=True).start()

    def listen(self):
        for line in self.stream:
            m = json.loads(line)
            job = self.jobs.pop(m["job"], None)
            if job:
                job["answer"], job["got"] = m, now()
                job["done"].set()
        for job in list(self.jobs.values()):
            job["done"].set()

    def send(self, message):
        with self.lock:
            self.count += 1
            message["job"] = self.count
            job = self.jobs[self.count] = {"done": threading.Event(), "sent": now()}
            self.conn.sendall(json.dumps(message).encode() + b"\n")
        return job

    def clock(self):
        best = None
        for _ in range(20):
            job = self.send({"clock": True})
            if not job["done"].wait(10) or "answer" not in job:
                raise SystemExit("agent %s does not answer" % self.name)
            trip = job["got"] - job["sent"]
            if best is None or trip < best[0]:
                best = (trip, (job["sent"] + job["got"]) / 2 - job["answer"]["now"])
        self.offset = best[1]
        return best[0]

    def start(self, *ops, worker="main", at=None):
        m = {"worker": worker, "ops": list(ops)}
        if at is not None:
            m["at"] = at - self.offset
        return self, self.send(m), ops

    def run(self, *ops, timeout=180, worker="main"):
        return wait(self.start(*ops, worker=worker), timeout)


def wait(started, timeout=180):
    peer, job, ops = started
    if not job["done"].wait(timeout) or "answer" not in job:
        # The worker may hang in a call on a dead volume: nothing more goes there.
        return [{"err": "no answer in %d s" % timeout, "hang": True, "op": o["op"], "id": o.get("id"), "parent": o.get("parent")} for o in ops]
    results = job["answer"]["results"]
    for r in results:
        for k in ("t0", "t1", "began", "seen"):
            if k in r:
                r[k] += peer.offset
        for k in ("saved", "refused"):
            for item in r.get(k, []):
                item[1] += peer.offset
    return results


# --- the rule for saves -----------------------------------------------------

def judge(saves, files):
    """saves: [{id, parent, path, mac, how, ok}], files: {path: [id, size, bad, parent]}.

    Returns what is wrong. A save with an error counts as made if the server has
    it; nobody was told that it is there, so it is no loss if not.
    """
    at = collections.defaultdict(list)
    read = set()
    for path, v in files.items():
        if v:
            at[v[0]].append(path)
            # The file says it too: the agent of a save that hung could not.
            read.update(v[3:4])
    made = [s for s in saves if s["ok"] or s["id"] in at]
    read |= {s["parent"] for s in made}
    read.discard(None)
    known = {s["id"]: s for s in saves}
    lost = [s for s in made if s["id"] not in at and s["id"] not in read]
    old = [{"path": p, "id": i} for i, paths in at.items() for p in paths if i in read and p == known.get(i, {}).get("path")]
    heads = [s for s in made if s["id"] not in read]
    return {
        "lost": lost,
        "old_version_shown": old,
        "damaged": {p: v for p, v in files.items() if v and v[2]},
        "twice": {i: p for i, p in at.items() if len(p) > 1 and i},
        "saves": len(made), "last_versions": len(heads),
        "copies_beside": sum(1 for s in heads if s["id"] in at and s["path"] not in at[s["id"]]),
    }


def followed(files, old, new, count):
    """Where the files of a folder are that got a new name. Nothing may be at the old one,
    no empty folder either."""
    return {"at_the_old_name": sum(p.split("/")[0] == old for p in files),
            "at_the_new_name": sum(p.startswith(new + "/") and v is not None for p, v in files.items()), "wanted": count}


class Run:
    def __init__(self, peers, options):
        self.p, self.o, self.n = peers, options, itertools.count(1)
        self.a, self.b, self.server = (peers[n] for n in ("a", "b", "server"))
        self.stamp = time.strftime("%H%M%S")
        self.top = "run-" + self.stamp
        self.rows = []
        self.unseen = set()  # rights that a Mac never saw
        self.log = open(os.path.join(options.out, "events.jsonl"), "a", buffering=1)

    # --- small helpers ---

    def note(self, kind, **what):
        self.log.write(json.dumps(dict(what, kind=kind, t=round(now(), 3))) + "\n")

    def row(self, case, ok, **numbers):
        r = dict(case=case, ok=bool(ok), **numbers)
        self.rows.append(r)
        self.note("result", **r)
        print("%-4s %-34s %s" % ("ok" if ok else "FAIL", case, " ".join("%s=%s" % (k, json.dumps(v) if isinstance(v, (dict, list)) else v) for k, v in numbers.items()))[:900], flush=True)

    def kept(self, ways):
        only = self.o.only.split(",") if self.o.only else ways
        return [w for w in ways if w in only and w not in self.o.skip.split(",")]

    def can(self, mac, way):
        return not (mac.name in self.o.not_inside and way in INSIDE)

    def sid(self, mac="s"):
        return "%s%s%d" % (mac, self.stamp, next(self.n))  # several threads ask

    def folder(self, name):
        """A new folder that all three see."""
        path = "%s/%s" % (self.top, name)
        self.server.run({"op": "mkdir", "path": path})
        self.everywhere(path)
        return path

    def everywhere(self, path, count=0, limit=90):
        """Wait until both clients list the folder (with at least count files)."""
        end = now() + limit
        for mac in (self.a, self.b):
            while True:
                r = mac.run({"op": "tree", "path": path, "names_only": True})[0]
                if not r.get("err") and "." not in r["errors"] and sum(1 for f in r["files"] if not f.endswith("/")) >= count:
                    break
                if now() > end:
                    raise SystemExit("mac %s does not see %s after %d s: %s" % (mac.name, path, limit, str(r)[:300]))
                time.sleep(0.2)

    def base(self, folder, count, prefix="f", size=65536):
        """count files that everybody has; returns {path: id}."""
        ids = {"%s/%s%02d" % (folder, prefix, n): self.sid() for n in range(count)}
        self.server.run(*[{"op": "save", "path": p, "id": i, "how": "new", "size": size} for p, i in ids.items()])
        self.everywhere(folder, count)
        for mac in (self.a, self.b):
            for p, i in ids.items():
                r = mac.run({"op": "watch", "path": p, "want": i, "timeout": 60})[0]
                if r.get("err"):
                    raise SystemExit("mac %s does not read %s: %s" % (mac.name, p, r))
        return ids

    def link(self, mac, state):
        if self.o.link is None:
            raise SystemExit("this case needs --link")
        subprocess.run(shlex.split(self.o.link) + [mac.name, state], check=True, stdout=subprocess.DEVNULL, timeout=60)
        self.note("link", mac=mac.name, state=state)

    def settle(self, folder, limit=None):
        """Wait until all three show the same files and nothing changes for 8 s."""
        limit = limit or self.o.settle
        began, last, since = now(), None, now()
        stored, stored_at = None, began  # when the server got its last file
        while True:
            started = [p.start({"op": "tree", "path": folder}, worker="look") for p in (self.a, self.b, self.server)]
            trees = [wait(s, 180)[0] for s in started]
            same = all(not t.get("err") and not t["errors"] and t["files"] == trees[2].get("files") for t in trees)
            if trees[2].get("files") != stored:
                stored, stored_at = trees[2].get("files"), now()
            key = json.dumps([t.get("files") for t in trees], sort_keys=True)
            if key != last:
                last, since = key, now()
            if same and now() - since >= 8:
                took, after = max(0.0, since - began), max(0.0, since - stored_at)
                break
            if now() - began > limit:
                took = after = None
                break
            time.sleep(1)
        out = {"settled_s": None if took is None else round(took, 1), "files": trees[2].get("files", {}),
               "after_the_server_s": None if after is None else round(after, 1)}
        if took is None:
            out["differ"] = {p.name: {k: v for k, v in t.get("files", {}).items() if out["files"].get(k, 0) != v}
                             or {"missing": [k for k in out["files"] if k not in t.get("files", {})][:8], "errors": t.get("errors"), "err": t.get("err")}
                             for p, t in zip((self.a, self.b), trees) if t.get("files") != out["files"] or t.get("errors")}
        self.note("tree", folder=folder, hidden=trees[2].get("hidden"), **out)
        return out

    def verdict(self, case, folder, saves, extra_ok=True, count=None, at_the_name=(), at=None, **numbers):
        """Settle, then hold every save against what the server has: also count files in all, and each of these saves under its own name.
        at is (the former name of a folder, where its files are now, how many)."""
        self.note("saves", folder=folder, saves=saves)
        s = self.settle(folder)
        j = judge(saves, {"%s/%s" % (folder, k): v for k, v in s["files"].items()})
        refused = collections.Counter(x["err"] for x in saves if x.get("err"))
        ok = extra_ok and not j["lost"] and not j["old_version_shown"] and not j["damaged"] and s["settled_s"] is not None and not any(x.get("hang") for x in saves)
        show = {k: v(j) if callable(v) else v for k, v in numbers.items()}
        if count is not None:
            show["files"], ok = len(s["files"]), ok and len(s["files"]) == count
        if at_the_name:
            show["replaced"] = sum((s["files"].get(os.path.relpath(c["path"], folder)) or [0])[0] == c["id"] for c in at_the_name)
            ok = ok and show["replaced"] == len(at_the_name)
        if at is not None:
            show.update(followed(s["files"], *at), twice=len(j["twice"]))
            ok = ok and not show["at_the_old_name"] and not j["twice"] and show["at_the_new_name"] == at[2]
        show.update(saves=j["saves"], last=j["last_versions"], copies=j["copies_beside"], settled_s=s["settled_s"], after_the_server_s=s["after_the_server_s"])
        for k in ("lost", "old_version_shown", "damaged", "twice"):
            if j[k]:
                show[k] = len(j[k])
                show[k + "_first"] = (j[k] if isinstance(j[k], list) else [list(x) for x in j[k].items()])[0]
        if refused:
            show["errors"] = dict(refused)
        if "differ" in s:
            show["differ"] = {k: str(v)[:240] for k, v in s["differ"].items()}
        self.row(case, ok, **show)

    def edits(self, started, how):
        """The ledger rows of edit commands. started: [(mac, results, ops)]."""
        saves = []
        for mac, results, ops in started:
            for r, c in zip(results, ops):
                if c["op"] not in ("edit", "save", "hwrite"):
                    continue
                if "skipped" in r:
                    self.note("skipped", mac=mac.name, path=c["path"], why=r["skipped"])
                    continue
                if "began" not in r and c["op"] == "edit" and r.get("err"):
                    self.note("skipped", mac=mac.name, path=c["path"], why=r["err"])
                    if not r.get("hang"):
                        continue
                saves.append({"id": c["id"], "parent": r.get("parent"), "path": c.get("path"), "mac": mac.name, "how": c.get("how", how), "ok": "err" not in r, "err": r.get("err"), "hang": r.get("hang", False), "t0": r.get("began", r.get("t0")), "t1": r.get("t1")})
        return saves

    # --- cases ---

    def case_see(self, label="see", rounds=None, ways=("new", "cp", "bincp", "rename", "swap", "inplace", "delete", "move", "folder move"), directions=None):
        rounds = rounds or self.o.rounds
        for way in self.kept(ways):
            for writer, reader in directions or ((self.a, self.b), (self.b, self.a)):
                if not self.can(writer, way):
                    continue
                times, odd, bad = [], collections.Counter(), []
                folder = self.folder("%s-%s-%s" % (label.replace(" ", "-"), way.replace(" ", "-"), writer.name))
                files = self.base(folder, rounds)
                for path, was in files.items():
                    sid, want, look = self.sid(writer.name), None, path
                    if way == "delete":
                        op, want = {"op": "unlink", "path": path}, "gone"
                    elif way == "move":
                        look = path + "-moved"
                        op, want = {"op": "rename", "path": path, "to": look}, was
                    elif way == "folder move":
                        sub = path + "-dir"
                        self.server.run({"op": "mkdir", "path": sub}, {"op": "save", "path": sub + "/x", "id": sid, "how": "new"})
                        reader.run({"op": "watch", "path": sub + "/x", "want": sid, "timeout": 60})
                        writer.run({"op": "watch", "path": sub + "/x", "want": sid, "timeout": 60})
                        look = sub + "-moved/x"
                        op, want = {"op": "rename", "path": sub, "to": sub + "-moved"}, sid
                    elif way == "new":
                        look = path + "-new"
                        op, want = {"op": "save", "path": look, "id": sid, "how": "new"}, sid
                    else:
                        op, want = {"op": "save", "path": path, "id": sid, "parent": was, "how": way}, sid
                    watching = reader.start({"op": "watch", "path": look, "want": want, "was": was, "timeout": 90}, worker="watch")
                    time.sleep(0.3)
                    done = writer.run(op)[0]
                    seen = wait(watching, 120)[0]
                    self.note("see", way=way, writer=writer.name, done=done, seen=seen)
                    odd.update({k.split(" of a save")[0]: v for k, v in seen.get("odd", {}).items()})
                    if done.get("err") or seen.get("err"):
                        bad.append(done.get("err") or "%s, last seen: %s" % (seen["err"], seen.get("last")))
                    else:
                        times.append(max(0.0, seen["seen"] - done["t1"]))
                numbers = {"median_s": round(statistics.median(times), 2), "max_s": round(max(times), 2)} if times else {}
                if odd:
                    numbers["seen_on_the_way"] = dict(odd)
                if bad:
                    numbers["wrong"] = bad[:3]
                self.row("%s: %s, %s to %s" % (label, way, writer.name, reader.name), not bad, n=len(times), **numbers)

    def case_fresh(self):
        """One Mac saves a file. The other one opens it a moment after the save is on the server.

        The number is the time from that open to the first read with the new bytes.
        --delays are the moments, --rounds the files of each line, --par the lines
        that run at the same time, each in its own folder. The reader has read the
        old file just before the save ("known"), or it never asked for the name.
        """
        delays = [float(d) for d in self.o.delays.split(",")]
        writer, reader = (self.a, self.b) if self.o.reader == "b" else (self.b, self.a)
        ways = [w for w in self.kept(("new", "cp", "rename", "swap", "inplace")) if self.can(writer, w)]
        cells = [(way, knows, d) for way in ways for knows in (True, False) for d in delays]

        def cell(n, way, knows, d):
            w = "fresh%d" % n  # a thread of its own in each agent
            folder = "%s/fresh-%s-%s-%g" % (self.top, way, "known" if knows else "new-name", d)
            self.server.run({"op": "mkdir", "path": folder}, worker=w)
            files = {"%s/f%02d" % (folder, i): None for i in range(self.o.rounds)}
            if way != "new":
                files = {p: self.sid() for p in files}
                self.server.run(*[{"op": "save", "path": p, "id": i, "how": "new", "size": self.o.size} for p, i in files.items()], worker=w)
            # The writer knows every file. The reader knows only the folder.
            end = now() + 90
            for mac in (writer, reader):
                while mac.run({"op": "stat", "paths": [folder]}, worker=w)[0].get("at", {}).get(folder) is None:
                    if now() > end:
                        raise SystemExit("mac %s does not see %s" % (mac.name, folder))
                    time.sleep(0.2)
            for p, i in files.items():
                r = writer.run({"op": "watch", "path": p, "want": i or "gone", "timeout": 90}, worker=w)[0]
                if r.get("err"):
                    raise SystemExit("mac %s does not read %s: %s" % (writer.name, p, r))
            times, uploads, firsts, odd, bad, slow = [], [], collections.Counter(), collections.Counter(), [], 0.0
            for path, was in files.items():
                sid = self.sid(writer.name)
                if knows:
                    r = reader.run({"op": "watch", "path": path, "want": was or "gone", "timeout": 90}, worker=w)[0]
                    if r.get("err"):
                        bad.append("before the save the reader had %s" % r.get("last"))
                        continue
                on_server = self.server.start({"op": "watch", "path": path, "want": sid, "was": was, "every": 0.01, "timeout": 120}, worker=w)
                done = writer.run({"op": "save", "path": path, "id": sid, "parent": was, "how": way, "size": self.o.size}, worker=w)[0]
                there = wait(on_server, 150)[0]
                if done.get("err") or there.get("err"):
                    bad.append(done.get("err") or "not on the server: %s" % there.get("last"))
                    continue
                seen = wait(reader.start({"op": "watch", "path": path, "want": sid, "was": was, "every": 0.02, "timeout": 120}, worker=w, at=there["seen"] + d), 150)[0]
                self.note("fresh", way=way, known=knows, delay=d, path=path, done=done, there=there, seen=seen)
                odd.update({k.split(" of a save")[0]: v for k, v in seen.get("odd", {}).items()})
                if seen.get("err"):
                    bad.append("%s, last seen: %s" % (seen["err"], seen.get("last")))
                    continue
                times.append(max(0.0, seen["seen"] - seen["t0"]))
                uploads.append(max(0.0, there["seen"] - done["t1"]))
                firsts["new" if seen["first"] == sid else "old" if seen["first"] == was else "none" if seen["first"] == "gone" else seen["first"]] += 1
                slow = max(slow, seen["longest"])
            numbers = {"median_s": round(statistics.median(times), 3), "max_s": round(max(times), 3), "longest_call_s": round(slow, 3),
                       "first_look": dict(firsts), "upload_median_s": round(statistics.median(uploads), 2)} if times else {}
            if odd:
                numbers["seen_on_the_way"] = dict(odd)
            if bad:
                numbers["wrong"] = bad[:3]
            self.row("fresh: %s, %s, %g s after the save" % (way, "known" if knows else "new name", d), not bad, n=len(times), **numbers)

        def safe(n, c):
            try:
                cell(n, *c)
            except SystemExit as e:
                self.row("fresh: %s, %s, %g s after the save" % (c[0], "known" if c[1] else "new name", c[2]), False, stopped=str(e))

        queue = list(enumerate(cells))
        lock = threading.Lock()

        def work():
            while True:
                with lock:
                    if not queue:
                        return
                    n, c = queue.pop(0)
                safe(n, c)

        threads = [threading.Thread(target=work) for _ in range(max(1, self.o.par))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    def case_many(self):
        """A teammate copies --files files into a folder. The other Mac opens them one after the other.

        The reads start when the server has all the files. With --churn the server
        goes on to add a file to the folder every 0.1 s meanwhile, as a teammate who
        still copies. The numbers are the seconds for one file.
        """
        writer, reader = (self.a, self.b) if self.o.reader == "b" else (self.b, self.a)
        n, folder, sid = self.o.files, self.folder("many"), self.sid(writer.name)
        filled = writer.run({"op": "fill", "path": folder, "id": sid, "files": n, "size": 16384}, timeout=3600)[0]
        if filled.get("err") or filled.get("refused"):
            raise SystemExit("the copy failed: %s" % str(filled)[:300])
        end = now() + 1800
        while True:
            have = self.server.run({"op": "tree", "path": folder, "names_only": True}, timeout=600)[0].get("files", {})
            if sum(1 for v in have.values() if v == 16384) >= n:
                break
            if now() > end:
                raise SystemExit("the server has %d of %d files after 30 minutes" % (len(have), n))
            time.sleep(0.2)
        stop = threading.Event()

        def churn():
            k = 0
            while not stop.is_set():
                self.server.run({"op": "save", "path": "%s/more%05d" % (folder, k), "id": self.sid(), "how": "new", "size": 4096}, worker="churn")
                k += 1
                time.sleep(0.1)

        more = threading.Thread(target=churn)
        if self.o.churn:
            more.start()
        began = now()
        got = reader.run(*[{"op": "watch", "path": "%s/f%04d" % (folder, i), "want": "%s.%d" % (sid, i), "every": 0.02, "timeout": 120} for i in range(n)], timeout=7200)
        took = now() - began
        stop.set()
        if self.o.churn:
            more.join()
        times = sorted(r["t1"] - r["t0"] for r in got if "seen" in r)
        bad = [r.get("err") or r.get("last") for r in got if "seen" not in r]
        first = collections.Counter("new" if r.get("looks") == 1 else "later" for r in got if "seen" in r)
        self.note("many", times=times, bad=bad[:20])
        self.row("many: %d fresh files%s" % (n, ", the folder still changes" if self.o.churn else ""), not bad and len(times) == n, n=len(times),
                 median_s=round(statistics.median(times), 4) if times else None, p95_s=round(times[int(len(times) * 0.95)], 4) if times else None,
                 max_s=round(times[-1], 3) if times else None, all_s=round(took, 1), first_look=dict(first), **({"wrong": bad[:3]} if bad else {}))

    def case_alone(self):
        """One Mac reads --files files twice while nobody changes anything.

        The numbers are the commands that reached the server's Redis proxy in that
        time, and its round trips (--counter), beside those of 20 s without work.
        """
        if not self.o.counter:
            raise SystemExit("this case needs --counter")
        reader, n, folder = (self.b if self.o.reader == "b" else self.a), self.o.files, self.folder("alone")
        filled = self.server.run({"op": "fill", "path": folder, "id": self.sid(), "files": n, "size": 16384}, timeout=3600)[0]
        if filled.get("err") or filled.get("refused"):
            raise SystemExit("the copy failed: %s" % str(filled)[:300])
        self.everywhere(folder, n, limit=900)
        time.sleep(30)  # the news of the copy is read

        def count():
            return json.loads(subprocess.run(shlex.split(self.o.counter), check=True, capture_output=True, timeout=60).stdout)

        idle = count()
        time.sleep(20)
        before, began = count(), now()
        numbers = {"idle_20s_commands": before["commands"] - idle["commands"], "idle_20s_round_trips": before["flushes"] - idle["flushes"]}
        for name in ("first", "second"):
            got = reader.run({"op": "tree", "path": folder}, timeout=7200)[0]
            good = sum(1 for v in got.get("files", {}).values() if v and v[1] == 16384 and not v[2])
            if got.get("err") or good != n:
                raise SystemExit("the %s read gave %d of %d files: %s" % (name, good, n, str(got.get("err") or got.get("errors"))[:200]))
            after = count()
            numbers[name + "_commands"], numbers[name + "_round_trips"] = after["commands"] - before["commands"], after["flushes"] - before["flushes"]
            numbers[name + "_s"] = round(now() - began, 1)
            before, began = after, now()
        self.row("alone: %d files read twice" % n, True, **numbers)

    def case_reads(self):
        """Both Macs save and read the same files at random, --saves saves in all.

        Each file has one writer, so its versions have an order. Every read must
        show one whole version, one that was saved before the read ended, and no
        older one than this Mac showed before. A file whose writer moves it away to
        save it (swap) may be missing for a moment. Two things are counted and are
        no fault: "stale file handle" once from the Linux client when a file gets
        another number, and a half-written file on the Mac that writes it in place. The last number is how old the
        oldest answer was: the time since the save call of the next version ended.
        """
        folder = self.folder("reads")
        files = self.base(folder, 16, size=65536)
        paths = list(files)
        ways = [w for w in self.kept(("rename", "rename", "swap", "cp")) if w not in self.o.not_inside or w not in INSIDE]
        if not ways:
            raise SystemExit("no way to save is left")
        pick = random.Random(self.o.seed)
        # A file keeps its way to save: one that is moved away can be missing, the others never.
        way = {p: ways[i // 2 % len(ways)] for i, p in enumerate(paths)}
        owner = {p: (self.a, self.b)[i % 2] for i, p in enumerate(paths)}
        versions = {p: [{"id": i, "t0": 0.0, "t1": 0.0}] for p, i in files.items()}
        lock, left, reads, crashed = threading.Lock(), [self.o.saves], [], []
        done = threading.Event()

        def write(mac, seed):
            r, mine = random.Random(seed), [p for p in paths if owner[p] is mac]
            try:
                while True:
                    with lock:
                        if left[0] <= 0:
                            return
                        left[0] -= 1
                        path = r.choice(mine)
                        v = {"id": self.sid(mac.name), "t0": now(), "t1": None}
                        parent = versions[path][-1]["id"]
                        versions[path].append(v)
                    got = mac.run({"op": "save", "path": path, "id": v["id"], "parent": parent, "how": way[path], "size": r.choice((9000, 65536, 65536, 300000, 1 << 20))}, worker="w", timeout=300)[0]
                    with lock:
                        v["t1"], v["err"] = now(), got.get("err")
                    time.sleep(r.choice((0, 0.2, 1, 3)))
            except Exception as e:
                crashed.append(repr(e))

        def read(mac, seed):
            r = random.Random(seed)
            try:
                while not done.is_set():
                    path = r.choice(paths)
                    got = mac.run({"op": "read", "path": path}, worker="r", timeout=300)[0]
                    with lock:
                        reads.append((mac.name, path, got))
                    time.sleep(r.choice((0, 0.05, 0.5)))
            except Exception as e:
                crashed.append(repr(e))

        writers = [threading.Thread(target=write, args=(m, pick.random())) for m in (self.a, self.b)]
        readers = [threading.Thread(target=read, args=(m, pick.random())) for m in (self.a, self.b)]
        for t in writers + readers:
            t.start()
        for t in writers:
            t.join()
        time.sleep(10)  # the last saves reach the other Mac
        done.set()
        for t in readers:
            t.join()
        wrong, shown, oldest, missing, slowest, times = collections.Counter(), {}, 0.0, 0, 0.0, []
        known = collections.Counter()  # counted, and no fault of the volume
        examples, when = [], time.time() - now()  # when: a read's time on the clock of the servers' logs

        def note(kind, mac, path, got):
            wrong[kind] += 1
            if len(times) < 40:
                times.append({"kind": kind, "mac": mac, "file": os.path.basename(path), "way": way[path],
                              "from": time.strftime("%H:%M:%S", time.gmtime(got["t0"] + when)) + ("%.3f" % ((got["t0"] + when) % 1))[1:],
                              "s": round(got["t1"] - got["t0"], 3), "said": got.get("err") or got.get("bad")})
            if len(examples) < 6:
                examples.append("%s on %s, %s: %s" % (kind, mac, os.path.basename(path), str({k: got.get(k) for k in ("id", "bad", "err", "ids", "size")})[:160]))

        for mac, path, got in reads:
            slowest = max(slowest, got["t1"] - got["t0"])
            order = [v["id"] for v in versions[path]]
            if got.get("err"):
                if got.get("errno") == errno.ENOENT and way[path] == "swap":
                    missing += 1
                elif got.get("errno") == errno.ESTALE:
                    known["stale once"] += 1  # the Linux client, when a file gets another number (test/safe-save/README.md)
                else:
                    note("error", mac, path, got)
                continue
            if got.get("bad"):
                if way[path] in INSIDE and owner[path].name == mac:
                    known["half-written on the Mac that writes it"] += 1  # its own "cat >" is under way
                else:
                    note("not one whole version", mac, path, got)
                continue
            if got["id"] not in order:
                note("a version of another file", mac, path, got)
                continue
            n = order.index(got["id"])
            if versions[path][n]["t0"] > got["t1"]:
                note("a version from the future", mac, path, got)
            if n < shown.get((mac, path), 0):
                note("an older version than before", mac, path, got)
            shown[(mac, path)] = max(n, shown.get((mac, path), 0))
            if n + 1 < len(order) and versions[path][n + 1]["t1"] and not versions[path][n + 1].get("err"):
                oldest = max(oldest, got["t0"] - versions[path][n + 1]["t1"])
        saves = sum(len(v) - 1 for v in versions.values())
        refused = [v["err"] for vs in versions.values() for v in vs if v.get("err")]
        self.note("reads", wrong=dict(wrong), examples=examples, refused=refused[:10], wrong_reads=times)
        self.row("reads: two writers, two readers", not wrong and not crashed and not refused, saves=saves, reads=len(reads), seed=self.o.seed,
                 missing_during_a_swap=missing, oldest_answer_s=round(oldest, 1), slowest_read_s=round(slowest, 1), **{"known: " + k: v for k, v in known.items()},
                 **({"wrong": dict(wrong), "examples": examples} if wrong else {}), **({"refused_saves": refused[:3]} if refused else {}),
                 **({"driver_error": crashed} if crashed else {}))

    def case_same(self, label="same moment", pairs=(("cp", "cp"), ("bincp", "bincp"), ("rename", "rename"), ("swap", "swap"), ("rename", "cp"), ("cp", "rename"), ("inplace", "inplace"))):
        for left, right in [p for p in pairs if len(self.kept(p)) == 2 and self.can(self.a, p[0]) and self.can(self.b, p[1])]:
            folder = self.folder("%s-%s-%s" % (label.replace(" ", "-"), left, right))
            files = self.base(folder, self.o.files)
            lists = {m.name: [{"op": "edit", "path": p, "id": self.sid(m.name), "how": how, "think": 0.05} for p in files] for m, how in ((self.a, left), (self.b, right))}
            at = now() + 0.5
            started = [(m, m.start(*lists[m.name], at=at)) for m in (self.a, self.b)]
            saves = self.edits([(m, wait(s, 300), lists[m.name]) for m, s in started], "")
            self.verdict("%s: %s and %s" % (label, left, right), folder, self.bases(files) + saves)

    def case_gone(self, label="save and delete", ways=("rename", "inplace")):
        """a saves each of the files while b reads it and deletes it, at nearly the same moment.

        b's delete may remove the version that b read, nothing else: a's save stays
        under its name (or beside it), and both Macs show it again. a saves one file
        every --pace seconds; b deletes each one a random time from --window after its
        save, so the delete comes before, during and after the moment when the save
        reaches the server and when b hears of it. With --lead, b reads the file that
        many seconds before the save, and deletes it after: a write in place reaches
        the other Mac's reads at once."""
        rounds, pace = self.o.rounds, self.o.pace
        lo, hi = (float(x) for x in self.o.window.split(","))
        pick = random.Random(self.o.seed)
        for way in [w for w in self.kept(ways) if self.can(self.a, w)]:
            totals = collections.Counter()
            firsts = []
            for n in range(rounds):
                folder = self.folder("gone-%s-%d" % (way, n))
                files = self.base(folder, self.o.files)
                at = now() + 0.5
                saving, deleting = [], []
                for k, p in enumerate(files):
                    saving.append((at + k * pace, {"op": "edit", "path": p, "id": self.sid("a"), "how": way}))
                    off = pick.uniform(lo, hi)
                    if self.o.lead:
                        deleting.append((at + k * pace - self.o.lead, {"op": "rmseen", "path": p, "think": off + self.o.lead, "again": self.o.again}))
                    else:
                        deleting.append((at + k * pace + off, {"op": "rmseen", "path": p}))
                deleting.sort(key=lambda x: x[0])
                sa = [(self.a.start(c, worker="save", at=t), c) for t, c in saving]
                # Several workers: one waits in its delete while the next one is due.
                sb = [(self.b.start(c, worker="delete%d" % (k % 8), at=t), c) for k, (t, c) in enumerate(deleting)]
                saves = self.edits([(self.a, wait(s, 600), [c]) for s, c in sa], way)
                gone = [dict(wait(s, 600)[0], path=c["path"]) for s, c in sb]
                self.note("deletes", folder=folder, deletes=gone, saves=saves)
                s = self.settle(folder)
                there = {os.path.join(folder, k): v for k, v in s["files"].items()}
                where = {v[0]: p for p, v in there.items() if v}
                # What b showed: what it read, and with --again what it read just before the delete.
                seen = {r.get(k) for r in gone if "err" not in r for k in ("saw", "last")}
                c = totals
                for sv in saves:
                    c["saves"] += 1
                    if not sv["ok"]:
                        c["save_refused"] += 1
                    if sv["id"] in where:
                        c["kept"] += 1
                        c["at_name" if where[sv["id"]] == sv["path"] else "beside"] += 1
                    elif sv["id"] in seen:
                        c["deleted_after_seen"] += 1
                    elif sv["ok"]:
                        c["lost"] += 1
                        if len(firsts) < 3:
                            firsts.append({"path": sv["path"], "id": sv["id"], "t1": sv.get("t1")})
                for r in gone:
                    c["deletes"] += 1
                    c["delete_err"] += 1 if r.get("err") else 0
                    c["delete_saw_" + ("base" if r.get("saw") in files.values() else "gone" if r.get("saw") == "gone" else "save")] += 1
                    if r.get("last") is not None:  # read again just before the delete
                        c["at_delete_shows_" + ("base" if r["last"] in files.values() else "gone" if r["last"] == "gone" else "save")] += 1
                if s["settled_s"] is None:
                    c["not_settled"] += 1
                c["damaged"] += sum(1 for v in there.values() if v and v[2])
                self.note("gone round", way=way, round=n, **dict(c))
                print("     round %d: %s" % (n, " ".join("%s=%s" % kv for kv in sorted(c.items()))), flush=True)
            ok = not totals["lost"] and not totals["not_settled"] and not totals["damaged"]
            self.row("%s: %s" % (label, way), ok, rounds=rounds, files=self.o.files, window_s=self.o.window, **dict(totals), **({"lost_first": firsts} if firsts else {}))

    def case_mine(self):
        """b changes files that it made itself, and deletes each one at once: a copy over
        it, a tag, a date, a mode, a write in place; a new file; and a new file a few
        seconds later, when its upload has just ended. Nothing of it may stay. --files in
        all, spread over the seven ways."""
        each = max(1, self.o.files // 7)
        folder = self.folder("mine")
        b_info = self.b.info or self.b.run({"op": "info"})[0]
        darwin = b_info.get("system", "").split()[:1] == ["Darwin"]
        made = ("cp", "tag", "date", "mode", "inplace")
        for k, way in enumerate(made):
            self.b.run({"op": "fill", "path": folder, "files": each, "prefix": way, "id": self.sid("b"), "size": 16384}, timeout=3600)
        self.everywhere(folder, each * len(made), limit=1800)  # a lists them: they are on the server
        jobs = []
        for way in made:
            for n in range(each):
                p = "%s/%s%04d" % (folder, way, n)
                change = {"cp": {"op": "save", "path": p, "id": self.sid("b"), "how": "cp", "size": 9000},
                          "tag": {"op": "tag", "path": p, "id": self.sid("b")},
                          "date": {"op": "date", "path": p, "to": time.time() - 86400 * 3 + n},
                          "mode": {"op": "chmod", "path": p, "mode": 0o600},
                          "inplace": {"op": "save", "path": p, "id": self.sid("b"), "how": "inplace", "size": 16384}}[way]
                ops = [change, {"op": "unlink", "path": p}]
                if way == "tag" and not darwin:  # macOS already deletes the "._" file with its file
                    ops.append({"op": "unlink", "path": "%s/._%s%04d" % (folder, way, n)})
                jobs.append(ops)
        for n in range(each):
            p = "%s/new%04d" % (folder, n)
            jobs.append([{"op": "save", "path": p, "id": self.sid("b"), "how": "new", "size": 9000}, {"op": "unlink", "path": p}])
        started = [self.b.start(*ops, worker="mine%d" % (k % 4)) for k, ops in enumerate(jobs)]
        pick, at = random.Random(self.o.seed), now() + 0.5
        for n in range(each):  # the delete follows its own save, when the upload has just ended
            p, t = "%s/up%04d" % (folder, n), at + n * self.o.pace
            started.append(self.b.start({"op": "save", "path": p, "id": self.sid("b"), "how": "new", "size": 9000, "must": True},
                                        {"op": "sleep", "s": pick.uniform(4, 10)}, {"op": "unlink", "path": p}, worker="up%d" % (n % 128), at=t))
        errors = collections.Counter()
        for s in started:
            for r in wait(s, 3600):
                if r.get("err"):
                    errors[r["err"]] += 1
        s = self.settle(folder)
        left = sorted(s["files"])
        self.row("mine: %d deletes of files that this Mac changed just before" % (each * 7), not left and not errors and s["settled_s"] is not None,
                 still_there=len(left), **({"first": left[:5]} if left else {}), **({"errors": dict(errors)} if errors else {}), settled_s=s["settled_s"])

    def case_cost(self):
        """b deletes a folder of --files files (rm -r), near and far: how long it takes and,
        with --counter, how many requests the server got for one delete. --counter is a
        command that prints the server's count of requests ({"commands": N} or N)."""
        def counter():
            out = subprocess.run(shlex.split(self.o.counter), capture_output=True, text=True, timeout=60).stdout
            try:
                return int(json.loads(out)["commands"])
            except (ValueError, TypeError, KeyError):
                return int(out.strip())
        for state in ("near", "far"):
            if state == "far" and not self.o.link:
                continue
            folder = self.folder("cost-%s" % state)
            self.server.run({"op": "fill", "path": folder, "files": self.o.files, "id": self.sid(), "size": 4096}, timeout=1800)
            self.everywhere(folder, self.o.files, limit=600)
            if self.o.link:
                self.link(self.b, state)
            numbers = {}
            try:
                idle = None
                if self.o.counter:
                    c0, t0 = counter(), now()
                    time.sleep(30)
                    idle = (counter() - c0) / (now() - t0)
                    c0 = counter()
                r = self.b.run({"op": "rmtree", "path": folder}, timeout=7200)[0]
                took = r["t1"] - r["t0"]
                if idle is not None:
                    numbers.update(requests_per_delete=round((counter() - c0 - idle * took) / self.o.files, 2), idle_per_s=round(idle, 1))
            finally:
                if self.o.link:
                    self.link(self.b, "near")
            self.row("cost: rm -r of %d files, %s" % (self.o.files, state), not r.get("err"), seconds=round(took, 2),
                     ms_per_file=round(1000 * took / self.o.files, 2), **numbers, **({"err": r["err"]} if r.get("err") else {}))

    def case_again(self):
        """After two saves at the same moment, one goes on: without a look at the file, then after one."""
        for how in self.kept(("rename", "swap")):
            for when in ("at once", "later"):
                folder = self.folder("again-%s-%s" % (how, when.replace(" ", "-")))
                files = self.base(folder, self.o.files)

                def both(ops, macs, **k):
                    started = [(m, m.start(*ops[m.name], **k)) for m in macs]
                    return self.edits([(m, wait(s, 300), ops[m.name]) for m, s in started], how)

                saves = self.bases(files)
                first = {m.name: [{"op": "edit", "path": p, "id": self.sid(m.name), "how": how} for p in files] for m in (self.a, self.b)}
                saves += both(first, (self.a, self.b), at=now() + 0.5)
                mine = {(s["mac"], s["path"]): s["id"] for s in saves}
                goes_on = {p: self.b for p in files}
                if when == "later":  # the one whose version is beside the file
                    held = self.quiet(folder, 2 * len(files))
                    goes_on = {p: self.a if held.get(os.path.basename(p)) == mine[("b", p)] else self.b for p in files}
                again = {m.name: [{"op": "save", "path": p, "id": self.sid(m.name), "parent": mine[(m.name, p)], "how": how} for p in files if goes_on[p] is m] for m in (self.a, self.b)}
                saves += both(again, (self.a, self.b))
                self.verdict("again, %s: not read, %s" % (when, how), folder, saves, count=2 * len(files))
                if when == "later":  # now everybody has read everything
                    last = {m.name: [{"op": "edit", "path": p, "id": self.sid(m.name), "how": how} for p in files if goes_on[p] is m] for m in (self.a, self.b)}
                    saves += both(last, (self.a, self.b))
                    self.verdict("again, after a look, %s" % how, folder, saves, count=2 * len(files), at_the_name=[c for ops in last.values() for c in ops])

    def quiet(self, folder, count, limit=60):
        """What the server has, {name: id}, when that has not changed for 3 s. The clients read nothing."""
        end, last, since = now() + limit, None, now()
        while now() < end:
            files = {k: v and v[0] for k, v in self.server.run({"op": "tree", "path": folder})[0].get("files", {}).items()}
            if files != last:
                last, since = files, now()
            if len(files) >= count and now() - since > 3:
                break
            time.sleep(0.3)
        return last

    def case_behind(self):
        """a saves a file that b has read; b saves its own version a moment later.

        b may not know a's version yet. A program that first moves the old file
        away, and then deletes it, must not take a's version with it.
        """
        gaps = [float(g) for g in self.o.gaps.split(",")]
        for how in self.kept(("rename", "swap")):
            for first, second in ((self.a, self.b), (self.b, self.a)):
                folder = self.folder("behind-%s-%s" % (how, second.name))
                files = self.base(folder, max(len(gaps), self.o.files))
                saves = self.bases(files)
                for n, path in enumerate(files):
                    one = {"op": "edit", "path": path, "id": self.sid(first.name), "how": "rename", "think": 0.05}
                    two = {"op": "edit", "path": path, "id": self.sid(second.name), "how": how, "think": 0.05 + gaps[n % len(gaps)]}
                    at = now() + 0.1
                    started = [(m, m.start(c, at=at), c) for m, c in ((first, one), (second, two))]
                    saves += self.edits([(m, wait(s, 300), [c]) for m, s, c in started], "")
                at = {p: gaps[n % len(gaps)] for n, p in enumerate(files)}
                self.verdict("%s saves behind %s: %s" % (second.name, first.name, how), folder, saves, gaps=self.o.gaps, gap_of_lost=lambda j: sorted(at[x["path"]] for x in j["lost"]))

    @staticmethod
    def bases(files):
        return [{"id": i, "parent": None, "path": p, "mac": "server", "how": "new", "ok": True} for p, i in files.items()]

    def case_open(self):
        for holder, other in ((self.a, self.b), (self.b, self.a)):
            for what in ("replaced", "moved", "folder moved", "deleted"):
                for use in ("read", "write") if self.kept(("inplace",)) and self.can(holder, "inplace") else ("read",):
                    folder = self.folder("open-%s-%s-%s" % (what.replace(" ", "-"), use, holder.name))
                    size, rounds = 4 << 20, max(3, self.o.rounds // 2)
                    mixed, silent, errors, saves = [], [], collections.Counter(), []
                    for n in range(rounds):
                        sub = "%s/d%d" % (folder, n)
                        self.server.run({"op": "mkdir", "path": sub})
                        path, base = next(iter(self.base(sub, 1, size=size).items()))
                        saves += self.bases({path: base})
                        h = "h%s%d" % (use, next(self.n))
                        first = holder.run({"op": "open", "path": path, "h": h, "mode": "r" if use == "read" else "rw"}, {"op": "hread", "h": h, "at": 0, "blocks": 64})
                        sid, end = self.sid(other.name), path
                        if what == "replaced":
                            op, look, want = {"op": "save", "path": path, "id": sid, "parent": base, "how": "rename", "size": size}, path, sid
                            saves.append({"id": sid, "parent": base, "path": path, "mac": other.name, "how": "rename", "ok": True})
                        elif what == "moved":
                            end = path + "-moved"
                            op, look, want = {"op": "rename", "path": path, "to": end}, end, base
                        elif what == "folder moved":
                            end = sub + "-moved/" + os.path.basename(path)
                            op, look, want = {"op": "rename", "path": sub, "to": sub + "-moved"}, end, base
                        else:
                            op, look, want = {"op": "unlink", "path": path}, path, "gone"
                            saves[-1]["ok"] = False  # deleted by a person who knew it
                        did = other.run(op)[0]
                        seen = holder.run({"op": "watch", "path": look, "want": want, "timeout": 60, "was": base})[0]
                        if did.get("err") or seen.get("err") or first[-1].get("err"):
                            errors["set-up: %s" % (did.get("err") or seen.get("err") or first[-1].get("err"))] += 1
                            continue
                        if use == "read":
                            r = holder.run({"op": "hread", "h": h, "at": 512, "blocks": 512}, {"op": "hclose", "h": h})[0]
                            if r.get("err"):
                                errors[r["err"]] += 1
                            elif r["ids"] != [base]:
                                mixed.append(r["ids"])
                        else:
                            wid = self.sid(holder.name)
                            w, c = holder.run({"op": "hwrite", "h": h, "id": wid, "parent": base, "size": size}, {"op": "hclose", "h": h})
                            err = w.get("err") or c.get("err")
                            if err:
                                errors[err] += 1
                            saves.append({"id": wid, "parent": base, "path": end, "mac": holder.name, "how": "handle", "ok": not err, "err": err})
                            silent.append(wid)
                    name = "open file %s, then %s by %s" % (what, use, holder.name)
                    good = {"replaced": ("read",), "moved": ("read", "write"), "folder moved": ("read", "write"), "deleted": ("read",)}[what]
                    if use == "read":
                        # An error is honest for a file that is gone; bytes of another version are not.
                        self.row(name, not mixed and (what in ("replaced", "deleted") or not errors), n=rounds, errors=dict(errors), other_version=len(mixed))
                    else:
                        self.verdict(name, folder, saves, extra_ok=use not in good or not errors, n=rounds, refused=sum(errors.values()))

    def case_folder(self):
        for copier, other in ((self.a, self.b), (self.b, self.a)):
            for what in ("renamed", "parent renamed", "deleted"):
                self.copy_into(copier, other, what)

    def case_folder_far(self):
        """The same while the Mac that copies is 200 ms away."""
        for copier, other in ((self.a, self.b), (self.b, self.a)):
            self.link(copier, "far")
            try:
                time.sleep(5)
                for what in ("renamed", "deleted"):
                    self.copy_into(copier, other, what, note=", far")
            finally:
                self.link(copier, "near")
                time.sleep(5)

    def case_folder_offline(self):
        """The Mac that copies has no link while the other one renames the folder."""
        for copier, other in ((self.a, self.b), (self.b, self.a)):
            self.copy_into(copier, other, "renamed", note=", offline", outage=self.o.outage)

    def copy_into(self, copier, other, what, note="", outage=0):
        folder = self.folder("folder%s-%s-%s-%s" % (next(self.n), note.strip(", "), what.replace(" ", "-"), copier.name))
        # What the other one renames, its new name, and where the copy goes then.
        top, to, sub, end = {"parent renamed": ("mid", "moved", "mid/in", "moved/in")}.get(what, ("in", "out", "in", "out"))
        old, new = "%s/%s" % (folder, top), "%s/%s" % (folder, to)
        sub = "%s/%s" % (folder, sub)
        self.server.run(*[{"op": "mkdir", "path": p} for p in dict.fromkeys((old, sub))])
        before = self.base(sub, 3, prefix="old")
        sid = self.sid(copier.name)
        filling = copier.start({"op": "fill", "path": sub, "id": sid, "files": self.o.copied, "gap": 0.02}, worker="fill")
        other.run({"op": "watch", "path": sub + "/f0020", "want": sid + ".20", "timeout": 60})
        op = {"op": "rmtree", "path": old} if what == "deleted" else {"op": "rename", "path": old, "to": new}
        if outage:
            self.link(copier, "cut")
        try:
            did = other.run(op)[0]
            if outage:
                filled = wait(filling, 300)[0]
                time.sleep(outage)
        finally:
            if outage:
                self.link(copier, "near")
        filled = filled if outage else wait(filling, 300)[0]
        self.note("fill", did=did, filled=filled)
        saves = [{"id": i, "parent": None, "path": sub, "mac": copier.name, "how": "cp", "t1": t,
                  # What was there before the delete ended may be gone: it was deleted.
                  "ok": what != "deleted" or t > did.get("t1", 0)} for i, t, *_ in filled.get("saved", [])]
        numbers = {} if what == "deleted" else {"at": (top, end, len(before) + len(saves))}
        self.verdict("copy into a folder that %s has %s%s" % (other.name, what, note), folder, saves, extra_ok=not filled.get("err"),
                     other=did.get("err", "done"), copied=len(filled.get("saved", [])), refused=len(filled.get("refused", [])),
                     first_refusal=(filled.get("refused") or [[0, 0, "-"]])[0][2], **numbers)

    def case_offline(self):
        for away, home in ((self.a, self.b), (self.b, self.a)):
            for how in [w for w in self.kept(("cp", "rename", "swap")) if self.can(away, w) and self.can(home, w)]:
                folder = self.folder("offline-%s-%s" % (how, away.name))
                files = self.base(folder, 12)
                paths = list(files)
                away.run(*[{"op": "read", "path": p} for p in paths])
                self.link(away, "cut")
                try:
                    time.sleep(3)
                    ops = {m.name: [{"op": "edit", "path": p, "id": self.sid(m.name), "how": how} for p in paths[:8]]
                           + [{"op": "save", "path": "%s/new-%s-%d" % (folder, m.name, n), "id": self.sid(m.name), "how": "new"} for n in range(4)]
                           + [{"op": "save", "path": "%s/both-%d" % (folder, n), "id": self.sid(m.name), "how": "rename"} for n in range(3)]
                           for m in (away, home)}
                    ops[home.name] += [{"op": "rename", "path": paths[8], "to": paths[8] + "-moved"}]
                    ops[away.name] += [{"op": "edit", "path": paths[8], "id": self.sid(away.name), "how": how}, {"op": "edit", "path": paths[9], "id": self.sid(away.name), "how": how}]
                    started = [(m, m.start(*ops[m.name], worker="offline")) for m in (away, home)]
                    results = [(m, wait(s, 240), ops[m.name]) for m, s in started]
                    time.sleep(self.o.outage)
                finally:
                    self.link(away, "near")
                saves = self.edits(results, how)
                slow = max((s["t1"] - s["t0"] for s in saves if s["mac"] == away.name and s.get("t1") and s.get("t0")), default=0)
                self.verdict("offline %s, saves by %s" % (away.name, how), folder, self.bases(files) + saves, slowest_offline_save_s=round(slow, 2))

    def case_users(self):
        """The users of two Macs often have different numbers (501, 502): no bar between teammates."""
        for owner, other in ((self.a, self.b), (self.b, self.a)):
            folder = self.folder("users-%s" % owner.name)
            sub, base = folder + "/theirs", self.sid(owner.name)
            made = owner.run({"op": "mkdir", "path": sub}, {"op": "save", "path": sub + "/plan", "id": base, "how": "new"})
            other.run({"op": "watch", "path": sub + "/plan", "want": base, "timeout": 60})
            ops = [{"op": "edit", "path": sub + "/plan", "id": self.sid(other.name), "how": "rename"}, {"op": "save", "path": sub + "/new", "id": self.sid(other.name), "how": "new"}]
            saves = self.edits([(owner, made, [{"op": "mkdir"}, {"op": "save", "path": sub + "/plan", "id": base, "how": "new"}]), (other, other.run(*ops), ops)], "")
            self.verdict("folder of %s's user, saves by %s" % (owner.name, other.name), folder, saves)
        # The same with every other change, in folders of the other Mac's user and of
        # a program on the server (user 0), with the usual rights and private ones.
        pairs = [(self.a, self.b), (self.b, self.a), (self.server, self.a), (self.server, self.b)]
        lanes = [threading.Thread(target=self.lane, args=(owner, mac)) for owner, mac in pairs]
        for t in lanes:
            t.start()
        for t in lanes:
            t.join()
        self.row("rights that somebody else set are seen", not self.unseen, not_seen=sorted(self.unseen))

    def lane(self, owner, mac):
        for rights, folder, file in (("usual", 0o755, 0o644), ("private", 0o700, 0o600)):
            self.changes(owner, mac, rights, folder, file)
        self.read_only(owner, mac)

    def theirs(self, name, owner, mac, files, folders, folder_mode, file_mode):
        """A folder of owner's user with these files and folders, that mac sees."""
        top = "%s/%s-%s-%s" % (self.top, name, owner.name, mac.name)
        lane = "%s-%s" % (owner.name, mac.name)
        ids = {"%s/%s" % (top, f): self.sid(owner.name) for f in files}
        dirs = [top] + ["%s/%s" % (top, d) for d in folders]
        made = owner.run(*[{"op": "mkdir", "path": d, "ok": True} for d in dirs], *[{"op": "save", "path": p, "id": i, "how": "new"} for p, i in ids.items()],
                         *[{"op": "chmod", "path": p, "mode": file_mode} for p in ids], worker=lane)
        # A folder that is closed before its files are on the server keeps them out.
        wrong = ["not on the server: %s" % p for p in self.reach([(p, {p: {"id": i}}) for p, i in ids.items()], lane)[0]]
        made += owner.run(*[{"op": "chmod", "path": d, "mode": folder_mode} for d in reversed(dirs)], worker=lane)
        wrong += [r["err"] for r in made if r.get("err")]
        end = now() + 60
        while not wrong:
            at = self.server.run({"op": "stat", "paths": list(ids) + dirs}, worker=lane)[0].get("at", {})
            if all(at.get(p) and at[p]["mode"] == file_mode and at[p]["id"] == i for p, i in ids.items()) and all(at.get(d) and at[d]["mode"] == folder_mode for d in dirs):
                break
            if now() > end:
                wrong = ["not on the server after 60 s: %s" % {p: v for p, v in at.items()}]
            time.sleep(0.5)
        for p, i in ids.items():
            r = {} if wrong else mac.run({"op": "watch", "path": p, "want": i, "timeout": 60}, worker=lane)[0]
            if r.get("err"):
                wrong = ["%s: %s" % (p, r)]
        end = now() + 15
        while not wrong:  # the rights too: this Mac learns of them by its own way
            at = mac.run({"op": "stat", "paths": list(ids) + dirs}, worker=lane)[0].get("at", {})
            if all(at.get(p) and at[p]["mode"] == (file_mode if p in ids else folder_mode) for p in list(ids) + dirs):
                break
            if now() > end:
                self.unseen.add("%s: rights of %s's things" % (mac.name, owner.name))
                break
            time.sleep(0.5)
        self.note("theirs", top=top, wrong=wrong)
        return top, ids, wrong

    def changes(self, owner, mac, rights, folder_mode, file_mode):
        case = "%s changes %s's things, %s rights" % (mac.name, owner.name, rights)
        inside = [w for w in self.kept(("cp", "inplace")) if self.can(mac, w)]
        top, ids, wrong = self.theirs("users-" + rights, owner, mac, inside + ["rename", "moved", "gone", "dated", "moded", "tagged", "d-moved/x", "d-gone/x"],
                                      ["d-moved", "d-gone", "d-dated", "d-moded", "d-tagged"], folder_mode, file_mode)
        if wrong:
            return self.row(case, False, not_made=wrong[0][:300])
        t = lambda name: "%s/%s" % (top, name)  # noqa: E731
        new = {k: self.sid(mac.name) for k in ["new", "sub/x", "rename", "tagged", "d-tagged"] + inside}
        # what mac does, and what must be on the server afterwards: {path: None or a part of its stat}
        todo = [("new file", [{"op": "save", "path": t("new"), "id": new["new"], "how": "new"}], {t("new"): {"id": new["new"]}}),
                ("new folder", [{"op": "mkdir", "path": t("sub")}, {"op": "save", "path": t("sub/x"), "id": new["sub/x"], "how": "new"}], {t("sub/x"): {"id": new["sub/x"]}}),
                ("save by rename", [{"op": "save", "path": t("rename"), "id": new["rename"], "parent": ids[t("rename")], "how": "rename"}], {t("rename"): {"id": new["rename"]}}),
                ("rename a file", [{"op": "rename", "path": t("moved"), "to": t("moved-2")}], {t("moved"): None, t("moved-2"): {"id": ids[t("moved")]}}),
                ("rename a folder", [{"op": "rename", "path": t("d-moved"), "to": t("d-moved-2")}], {t("d-moved"): None, t("d-moved-2/x"): {"id": ids[t("d-moved/x")]}}),
                ("delete a file", [{"op": "unlink", "path": t("gone")}], {t("gone"): None}),
                ("delete a folder", [{"op": "rmtree", "path": t("d-gone")}], {t("d-gone"): None}),
                ("date of a file", [{"op": "date", "path": t("dated"), "to": 1600000000}], {t("dated"): {"date": 1600000000}}),
                ("date of a folder", [{"op": "date", "path": t("d-dated"), "to": 1600000000}], {t("d-dated"): {"date": 1600000000}}),
                ("rights of a file", [{"op": "chmod", "path": t("moded"), "mode": 0o640}], {t("moded"): {"mode": 0o640}}),
                ("rights of a folder", [{"op": "chmod", "path": t("d-moded"), "mode": 0o750}], {t("d-moded"): {"mode": 0o750}}),
                ("tag of a file", [{"op": "tag", "path": t("tagged"), "id": new["tagged"]}], {t("._tagged"): {}}),
                ("tag of a folder", [{"op": "tag", "path": t("d-tagged"), "id": new["d-tagged"]}], {t("._d-tagged"): {}})]
        todo += [("save in place, " + w, [{"op": "save", "path": t(w), "id": new[w], "parent": ids[t(w)], "how": w}], {t(w): {"id": new[w]}}) for w in inside]
        lane = "%s-%s" % (owner.name, mac.name)
        refused = {}
        for name, ops, _ in todo:
            errors = [r["err"] for r in mac.run(*ops, worker=lane) if r.get("err")]
            if errors:
                refused[name] = errors[0]
        waiting, at = self.reach([(name, want) for name, _, want in todo if name not in refused], lane)
        # Whose are the things afterwards? The user of a file must not change by a teammate's save.
        users = collections.defaultdict(list)
        for p, v in sorted(at.items()):
            if v:
                users[str(v["user"])].append(p[len(top) + 1:])
        self.note("changes", case=case, refused=refused, waiting=waiting, at=at)
        numbers = {"tried": len(todo), "on_the_server": len(todo) - len(refused) - len(waiting)}
        if refused:
            numbers["refused"] = refused
        if waiting:
            numbers["never_there"] = waiting
        self.row(case, not refused and not waiting, **numbers, users=dict(users))

    def reach(self, wants, lane, limit=45):
        """Waits until the server has what each of wants says; returns the names of the rest."""
        end, at = now() + limit, {}
        while True:
            at = self.server.run({"op": "stat", "paths": sorted({p for _, want in wants for p in want})}, worker=lane)[0].get("at", {})
            rest = [name for name, want in wants
                    if not all((at.get(p) is None) if v is None else (at.get(p) and all(at[p][k] == x for k, x in v.items())) for p, v in want.items())]
            if not rest or now() > end:
                return rest, at
            time.sleep(0.5)

    def read_only(self, owner, mac):
        """A file with the rights 444 and a folder with 555: a change is refused at
        once, on the owner's Mac and on the other one. Whoever wants to can unlock them."""
        lane, no = "%s-%s" % (owner.name, mac.name), {}
        ways = self.kept(("cp", "inplace"))
        who = [m for m in (owner, mac) if m is not self.server]
        files = ["%s-%s" % (w, m.name) for m in who for w in ways] + ["tagged", "replaced"]
        top, ids, wrong = self.theirs("users-locked", owner, mac, files, [], 0o755, 0o444)
        locked, held, more = self.theirs("users-closed", owner, mac, ["writable"], [], 0o555, 0o644)
        case = "%s's read-only things, changes by %s" % (owner.name, mac.name)
        if wrong or more:
            return self.row(case, False, not_made=(wrong + more)[0][:300])
        for m in who:
            tries = [("%s by %s" % (w, m.name), {"op": "save", "path": "%s/%s-%s" % (top, w, m.name), "id": self.sid(m.name), "how": w}) for w in ways]
            tries.append(("new file in the folder by " + m.name, {"op": "save", "path": "%s/new-%s" % (locked, m.name), "id": self.sid(m.name), "how": "new"}))
            for name, op in tries:
                r = m.run(op, worker=lane)[0]
                no[name] = [r.get("err") or "taken", round(r.get("t1", 0) - r.get("t0", 0), 2), r.get("errno") in (errno.EACCES, errno.EPERM, errno.EROFS) and r["t1"] - r["t0"] < 1]
        time.sleep(5)
        at = self.server.run({"op": "stat", "paths": list(ids) + [locked + "/new-" + m.name for m in who]}, worker=lane)[0].get("at", {})
        changed = [p for p, v in at.items() if (v and v["id"]) != ids.get(p)]
        # A file in the closed folder is still a file with its own rights.
        inside = [w for w in ways if self.can(mac, w)][:1]
        if inside:
            sid = self.sid(mac.name)
            r = mac.run({"op": "save", "path": locked + "/writable", "id": sid, "parent": held[locked + "/writable"], "how": inside[0]}, worker=lane)[0]
            if r.get("err") or self.reach([("in the closed folder", {locked + "/writable": {"id": sid}})], lane)[0]:
                more = ["save in a writable file of the closed folder: %s" % r.get("err", "never there")]
        # As on every disk: a program that replaces the file may do so, a tag can be
        # set, and after "unlock" everything goes.
        free = {k: self.sid(mac.name) for k in ("replaced", "tagged", "open", "new")}
        done = mac.run({"op": "save", "path": top + "/replaced", "id": free["replaced"], "parent": ids[top + "/replaced"], "how": "rename"}, {"op": "tag", "path": top + "/tagged", "id": free["tagged"]},
                       {"op": "chmod", "path": top + "/tagged", "mode": 0o644}, {"op": "chmod", "path": locked, "mode": 0o755},
                       {"op": "save", "path": top + "/tagged", "id": free["open"], "parent": ids[top + "/tagged"], "how": "cp" if self.can(mac, "cp") and self.kept(("cp",)) else "rename"},
                       {"op": "save", "path": locked + "/new", "id": free["new"], "how": "new"}, worker=lane)
        errors = more + [r["err"] for r in done if r.get("err")]
        waiting, _ = self.reach([("replaced", {top + "/replaced": {"id": free["replaced"]}}), ("tag", {top + "/._tagged": {}}), ("unlocked file", {top + "/tagged": {"id": free["open"]}}), ("unlocked folder", {locked + "/new": {"id": free["new"]}})], lane)
        self.note("read only", case=case, tries=no, at=at, errors=errors)
        numbers = {"tried": len(no), "refused_at_once": sum(1 for v in no.values() if v[2])}
        if numbers["refused_at_once"] < len(no):
            numbers["not"] = {k: v[:2] for k, v in no.items() if not v[2]}
        if changed:
            numbers["changed_on_the_server"] = [p[len(self.top) + 1:] for p in changed]
        if errors or waiting:
            numbers.update(after_unlock=errors[:3], never_there=waiting)
        self.row(case, len(numbers) == 2 and numbers["refused_at_once"] == len(no), **numbers)

    def case_far(self):
        folder = self.folder("crowd")
        self.server.run({"op": "fill", "path": folder, "id": self.sid(), "files": 5000, "size": 4096}, timeout=900)
        self.everywhere(folder, 5000, limit=300)
        for away, home in ((self.b, self.a), (self.a, self.b)):
            self.link(away, "far")
            try:
                time.sleep(5)
                self.case_see("%s is far" % away.name, rounds=3, ways=("new", "rename", "inplace", "delete"))
                self.case_same("same moment, %s is far" % away.name, pairs=(("rename", "rename"), ("cp", "cp")))
                sid = self.sid(home.name)
                filling = home.start({"op": "fill", "path": folder, "id": sid, "files": 100, "first": 6000 if home is self.a else 7000, "gap": 0.05}, worker="fill")
                listed, errors, want = [], collections.Counter(), {"f%04d" % n for n in range(5000)}
                while not filling[1]["done"].is_set() or len(listed) < 3:
                    r = away.run({"op": "tree", "path": folder, "names_only": True}, timeout=300)[0]
                    if r.get("err") or r["errors"]:
                        errors[str(r.get("err") or r["errors"])[:120]] += 1
                    elif want - set(r["files"]):
                        errors["%d files missing in the list" % len(want - set(r["files"]))] += 1
                    listed.append(round(r.get("t1", 0) - r.get("t0", 0), 1))
                filled = wait(filling, 300)[0]
                self.row("5,000 files listed by %s, far" % away.name, not errors and len(filled.get("saved", [])) == 100, seconds=listed, errors=dict(errors), saved_meanwhile=len(filled.get("saved", [])))
            finally:
                self.link(away, "near")
                time.sleep(5)

    def case_mix(self):
        folder = self.folder("mix")
        files = {}
        for d in ("one", "two", "three"):
            self.server.run({"op": "mkdir", "path": "%s/%s" % (folder, d)})
            files.update(self.base("%s/%s" % (folder, d), 8, size=100000))
        pick, end, saves, lock = random.Random(self.o.seed), now() + self.o.minutes * 60, self.bases(files), threading.Lock()
        paths, crashed, cut = list(files), [], []

        def work(mac, worker, seed, mine):
            # Two programs of one Mac never save the same file: there the later
            # one replaces the earlier one, as on any disk, and that is no loss.
            r = random.Random(seed)
            try:
                while now() < end:
                    how = r.choice([w for w in self.kept(("rename", "rename", "swap", "cp", "cp", "bincp") + (("inplace",) if self.o.inplace else ())) if self.can(mac, w)])
                    ops = [{"op": "edit", "path": r.choice(mine), "id": None, "how": how, "size": r.choice((9000, 100000, 100000, 3 << 20)), "think": r.choice((0, 0.1, 1.5))}]
                    if r.random() < 0.1:
                        # A new file, or the next version if the name is there by now.
                        ops = [{"op": "edit", "create": True, "path": "%s/new-%d%s" % (os.path.dirname(ops[0]["path"]), r.randrange(3), worker), "id": None, "how": "rename", "size": 20000}]
                    with lock:
                        ops[0]["id"] = self.sid(mac.name)
                    got = mac.run(*ops, worker=worker, timeout=240)
                    with lock:
                        saves.extend(self.edits([(mac, got, ops)], how))
                    if got[0].get("hang"):
                        return
                    time.sleep(r.choice((0, 0.2, 1, 3)))
            except Exception as e:
                crashed.append(repr(e))

        threads = [threading.Thread(target=work, args=(m, "w%d" % w, pick.random(), paths[w::2])) for m in (self.a, self.b) for w in range(2)]
        for t in threads:
            t.start()
        cuts = 0
        while self.o.link and self.o.cuts and now() < end - 60:
            time.sleep(pick.uniform(20, 40))
            mac = pick.choice((self.a, self.b))
            began = now()
            self.link(mac, "cut")
            time.sleep(pick.uniform(5, 40))
            self.link(mac, "near")
            cut.append((mac.name, began, now() + 20))  # 20 s to notice that the server is back
            cuts += 1
        for t in threads:
            t.join()
        slow = sorted((s["t1"] - s["t0"] for s in saves if s.get("t1") and s.get("t0")), reverse=True)
        # A Mac that has its server must take every save.
        # One that never answered has no times: it counts, whatever the link did.
        refused = [s for s in saves if s.get("err") and not (s.get("t0") and s.get("t1") and any(m == s["mac"] and s["t0"] < e and s["t1"] > b for m, b, e in cut))]
        self.note("refused", saves=refused)
        self.verdict("mix, %g minutes" % self.o.minutes, folder, saves, extra_ok=not crashed and not refused, cuts=cuts, refused_with_server=len(refused), refused_files=len({(s["mac"], s["path"]) for s in refused}), seed=self.o.seed, slowest_save_s=[round(x, 1) for x in slow[:3]], **({"driver_error": crashed} if crashed else {}))


def known(word, tokens):
    """tokens are the lines of the token file: the word itself, or sha256:HEX of it."""
    if not isinstance(word, str) or not word or word.startswith("sha256:"):
        return False
    return word in tokens or "sha256:" + hashlib.sha256(word.encode()).hexdigest() in tokens


def meet(listen, tokens, names):
    host, port = listen.rsplit(":", 1)
    s = socket.create_server((host, int(port)))
    peers = {}
    print("waiting for %s on %s" % (", ".join(names), listen), flush=True)
    while set(names) - set(peers):
        conn, addr = s.accept()
        conn.settimeout(20)
        stream = conn.makefile("rb")
        try:
            hello = json.loads(stream.readline(4096))
        except (ValueError, OSError):
            conn.close()
            continue
        if not known(hello.get("token"), tokens) or hello.get("hello") not in names:
            conn.close()
            continue
        conn.settimeout(None)
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        p = peers[hello["hello"]] = Peer(hello["hello"], conn, stream)
        trip = p.clock()
        info = p.info = p.run({"op": "info"})[0]
        print("%s: %s, round trip %.1f ms" % (p.name, info, trip * 1000), flush=True)
        if not info.get("own_volume"):
            raise SystemExit("%s: the test folder is not on a mounted volume" % p.name)
    return peers


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--listen")
    a.add_argument("--token", help="file with the words that an agent may say, one in a line, or sha256:HEX of a word")
    a.add_argument("--out", default="results")
    a.add_argument("--link", help="command that sets a Mac's link; gets the Mac and near, far or cut")
    a.add_argument("--skip", default="", help="ways to save that are left out, for example inplace,cp")
    a.add_argument("--not-inside", default="", metavar="MACS", help="Macs (a, b or ab) that cannot write inside a file: they save in the other ways only")
    a.add_argument("--only", default="", help="only these ways to save")
    a.add_argument("--rounds", type=int, default=6)
    a.add_argument("--copied", type=int, default=200, help="folder: how many files are copied, at least 40")
    a.add_argument("--files", type=int, default=20)
    a.add_argument("--pace", type=float, default=0.1, help="gone: seconds from one save to the next")
    a.add_argument("--window", default="4,10", help="gone: a delete comes this many seconds (from,to) after its save")
    a.add_argument("--lead", type=float, default=0, help="gone: b reads the file this many seconds before the save")
    a.add_argument("--again", action="store_true", help="gone with --lead: b reads the file again just before the delete")
    a.add_argument("--minutes", type=float, default=10)
    a.add_argument("--settle", type=float, default=240, help="most seconds until all show the same")
    a.add_argument("--gaps", default="0.2,0.5,1,1.5,2,3,4,6", help="behind: seconds between the two saves")
    a.add_argument("--outage", type=float, default=20)
    a.add_argument("--delays", default="0.1,1,5", help="fresh: seconds between the save on the server and the open")
    a.add_argument("--size", type=int, default=65536, help="fresh: bytes of each file")
    a.add_argument("--par", type=int, default=1, help="fresh: lines that run at the same time")
    a.add_argument("--reader", default="b", choices=MACS, help="fresh: the Mac that opens; the other one saves")
    a.add_argument("--counter", default="", help="alone/cost: command that prints the proxy's counters as JSON (commands, flushes) or server request count")
    a.add_argument("--churn", action="store_true", help="many: the folder goes on to change during the reads")
    a.add_argument("--saves", type=int, default=300, help="reads: saves in all")
    a.add_argument("--cuts", action="store_true", help="mix: cut one Mac off now and then")
    a.add_argument("--inplace", action="store_true", help="mix: also saves that write inside a file")
    a.add_argument("--seed", type=int, default=int(time.time()) % 100000)
    a.add_argument("cases", nargs="*")
    o = a.parse_args()
    unknown = [c for c in o.cases if not hasattr(Run, "case_" + c)]
    if unknown or not o.cases or not o.listen:
        a.error("name the cases: see fresh many reads alone same gone mine cost behind again users open folder folder_far folder_offline offline far mix (and --listen, --token)")
    os.makedirs(o.out, exist_ok=True)
    with open(o.token) as f:
        tokens = f.read().split()
    run = Run(meet(o.listen, tokens, MACS + ("server",)), o)
    for case in o.cases:
        try:
            getattr(run, "case_" + case)()
        except SystemExit as e:
            run.row(case, False, stopped=str(e))
    bad = [r["case"] for r in run.rows if not r["ok"]]
    with open(os.path.join(o.out, "results.json"), "w") as f:
        json.dump(run.rows, f, indent=1)
    for p in run.p.values():
        p.send({"bye": True})
    print("%d of %d right%s" % (len(run.rows) - len(bad), len(run.rows), "; wrong: " + "; ".join(bad) if bad else ""), flush=True)
    sys.stdout.flush()
    os._exit(1 if bad else 0)


if __name__ == "__main__":
    main()
