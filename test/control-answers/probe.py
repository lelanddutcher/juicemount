#!/usr/bin/env python3
"""probe.py [options] <juicefs mount> <folder in it>

Does an exchange on a juicefs control file get its own answer?

An exchange is what the app does: open the file, write one message, read the
answer behind it, close. A child process that shares the descriptor for a
moment (the app starts helpers all the time) must not make the next exchange
read the old answer. See README.md.

It makes files and folders in the folder. Run it on a private mount, never on
somebody's volume. Exit 0: every answer was right. 1: one was wrong. 2: the
probe could not run.
"""
import argparse
import errno
import itertools
import os
import struct
import sys
import threading
import time

TAGGED, MARK, HEAD, RMR = 1 << 31, 0xA6, 13, 1002


class Unknown(Exception):
    """There is no answer that is surely ours."""


class Client:
    def __init__(self, mount, ids, patience=10):
        self.mount, self.ids, self.patience = mount, ids, patience
        self.number = itertools.count(int.from_bytes(os.urandom(7), "big") << 4)
        self.children = []

    def exchange(self, cmd, body, want, hold=None, file=".control"):
        """The answer to one message, want bytes. hold: a child has a copy of the descriptor for so many
        seconds after the answer; "mid": while the message runs, and closes it then."""
        number = next(self.number) & 0xFFFFFFFFFFFFFFFF
        ids = self.ids and cmd != RMR
        if ids:
            body, cmd = struct.pack(">Q", number) + body, cmd | TAGGED
        fd = os.open(f"{self.mount}/{file}", os.O_RDWR)
        try:
            message = struct.pack(">II", cmd, len(body)) + body
            went = os.write(fd, message)
            if went != len(message):  # the kernel hands on a long message in parts, and one was refused
                raise Unknown(f"only {went} of {len(message)} bytes were taken")
            if hold == "mid":
                self.children.append(self.child(fd, 0))
            answer, end, pause = b"", time.monotonic() + self.patience, 0.0002
            head = HEAD if ids else 0
            while len(answer) < head + want:
                if cmd == RMR and len(answer) % 17 == 1:  # parts of 17 bytes on the way, then one byte
                    break
                part = os.read(fd, head + want - len(answer))
                answer += part
                if ids and len(answer) >= HEAD:
                    if answer[0] != MARK or struct.unpack(">Q", answer[1:9])[0] != number:
                        raise Unknown(answer[:HEAD].hex())
                    if len(answer) >= HEAD + struct.unpack(">I", answer[9:13])[0]:
                        break
                elif ids and answer and answer[0] != MARK:
                    raise Unknown(answer.hex())
                if not part:
                    if time.monotonic() > end or (answer and not ids and cmd != RMR and time.monotonic() > end - self.patience + 0.2):
                        break  # a shorter answer than the usual one
                    time.sleep(pause)
                    pause = min(pause * 2, 0.02)
            if not answer:
                raise Unknown("no answer")
            if hold is not None and hold != "mid":
                self.children.append(self.child(fd, hold))
        finally:
            os.close(fd)
        return answer[head:]

    def child(self, fd, hold):
        if threading.active_count() > 1:
            # Not fork(): on Linux it copies the memory pages that another
            # thread's read of a control file is being written to, and that
            # thread then sees old memory (NOTES of open(2) on O_DIRECT). The
            # app does not do it either: it starts children with vfork.
            os.set_inheritable(fd, True)
            return os.posix_spawn("/bin/sleep", ["sleep", str(hold)], os.environ)
        child = os.fork()
        if child == 0:
            if hold:
                time.sleep(hold)
            os._exit(0)
        return child

    def reap(self, wait=False):
        left = []
        for c in self.children:
            if os.waitpid(c, 0 if wait else os.WNOHANG)[0] == 0:
                left.append(c)
        self.children = left


class Kinds:
    """One call of each kind sends a message whose right answer differs from the one before."""

    def __init__(self, client, folder):
        self.c, self.where = client, f"{client.mount}/{folder}"
        self.parent = os.stat(self.where).st_ino
        self.run, self.files, self.last = f"{os.getpid():x}", [], 0
        for i in range(2):
            path = f"{self.where}/probe-{self.run}-{i}"
            with open(path, "wb") as f:
                f.write(b"x" * (100 + i))
            self.files.append(os.stat(path).st_ino)
        self.next = self.end = 0
        self.first_other = self.pin_answers()
        self.taken = f"taken-{self.run}"
        os.mkdir(f"{self.where}/{self.taken}")

    def reserve(self, n, hold=None, file=".control"):
        r = self.c.exchange(1101, struct.pack(">I", n), 13, hold, file)
        if len(r) != 13 or r[0]:
            raise Unknown(r.hex())
        return struct.unpack(">QI", r[1:])

    def number(self, n=1):
        """n numbers in a row that juicefs holds for us. A new range is an exchange, so it is rare."""
        if self.end - self.next < n:
            self.next, got = self.reserve(1024)
            self.end = self.next + got
        self.next += n
        return self.next - n

    def start_clean(self):
        """Nothing of the exchanges before this: an exchange with no child drops an old buffer."""
        self.c.reap(wait=True)
        self.c.exchange(1105, b"\x63", 1)
        self.c.exchange(1105, b"\x63", 1, file=".jmcontrol")
        self.give_back()
        self.number()

    def give_back(self):
        """juicefs holds 65,536 numbers at most."""
        if self.end > self.next:
            self.c.exchange(1103, struct.pack(">QI", self.next, self.end - self.next), 5)
        self.next = self.end = 0

    def pin_answers(self):
        return [self.c.exchange(1105, struct.pack(">BQ", op, self.files[0]), 34 if op == 3 else 1) for op in (2, 3)]

    def ask_reserve(self, i, hold, file):
        first, n = self.reserve(1 + i % 3, hold, file)
        ok = n == 1 + i % 3 and first > self.last
        self.last = max(self.last, first)
        return ok, f"{n} from {first}"

    def ask_mkdir(self, i, hold, file):
        name = self.taken if i % 2 else f"d-{self.run}-{i}-{file[1]}-{hold}"
        ino = self.number()
        r = self.c.exchange(1102, struct.pack(">QQHHB", self.parent, ino, 0o755, 0, len(name)) + name.encode(), 1, hold, file)
        if i % 2:
            return r == bytes([errno.EEXIST]), r.hex()
        return r == b"\0" and os.stat(f"{self.where}/{name}").st_ino == ino, r.hex()

    def ask_release(self, i, hold, file):
        n = 1 + i % 3
        r = self.c.exchange(1103, struct.pack(">QI", self.number(n), n), 5, hold, file)
        return r == struct.pack(">BI", 0, n), r.hex()

    def ask_create(self, i, hold, file):
        name, ino = f"f-{self.run}-{i}-{file[1]}-{hold}".encode(), self.number()
        data = b"hello %d\n" % i
        f = struct.pack(">QQHHQIB", self.parent, ino, 0o644, 0, int(time.time()), 0, len(name)) + name + struct.pack(">I", len(data)) + data
        r = self.c.exchange(1104, struct.pack(">H", 1) + f, 13, hold, file)
        return r == b"\xa5\0\0\1\0" + struct.pack(">Q", ino) and os.stat(f"{self.where}/{name.decode()}").st_ino == ino, r.hex()

    def ask_large(self, i, hold, file):
        """New files in a message that the kernel hands on in parts: 70 KB, 300 KB, 1.9 MB."""
        body, made = b"", []
        for n, size in enumerate(((70_000,), (300_000,), (1 << 20, 850_000))[i % 3]):
            name, ino, data = f"l-{self.run}-{i}-{n}-{file[1]}-{hold}".encode(), self.number(), os.urandom(1024) * (size // 1024) + b"x" * (size % 1024)
            body += struct.pack(">QQHHQIB", self.parent, ino, 0o644, 0, int(time.time()), 0, len(name)) + name + struct.pack(">I", len(data)) + data
            made.append((f"{self.where}/{name.decode()}", ino, data))
        r = self.c.exchange(1104, struct.pack(">H", len(made)) + body, 4 + 9 * len(made), hold, file)
        right = r == struct.pack(">BBH", 0xA5, 0, len(made)) + b"".join(struct.pack(">BQ", 0, ino) for _, ino, _ in made)
        for path, _, data in made:
            with open(path, "rb") as f:
                right = f.read() == data and right
            os.unlink(path)
        return right, r.hex()

    def ask_pin(self, i, hold, file):
        op = (2, 3)[i % 2]
        r = self.c.exchange(1105, struct.pack(">BQ", op, self.files[0]), len(self.first_other[i % 2]), hold, file)
        return r == self.first_other[i % 2], r.hex()

    def ask_policy(self, i, hold, file):
        r = self.c.exchange(1106, b"\1\4" if i % 2 else b"\1", 13 if i % 2 else 11, hold, file)
        return len(r) == (13 if i % 2 else 11) and r[0] == 0 and bool(r[1] & 4) == bool(i % 2), r.hex()

    def ask_refresh(self, i, hold, file):
        r = self.c.exchange(1107, struct.pack(">BQ", 2, self.files[i % 2]), 18, hold, file)
        return len(r) == 18 and r[0] == 0 and struct.unpack(">Q", r[2:10])[0] == 100 + i % 2, r.hex()

    def ask_rmr(self, i, hold, file):
        """Not a message of the app: "juicefs rmr", which a cancelled request stops in the middle."""
        name = f"r-{self.run}-{i}-{file[1]}-{hold}"
        os.mkdir(f"{self.where}/{name}")
        for n in range(60):
            open(f"{self.where}/{name}/{n}", "w").close()
        r = self.c.exchange(RMR, struct.pack(">QB", self.parent, len(name)) + name.encode(), 1 << 16, hold, file)
        return r[-1:] == b"\0" and name not in os.listdir(self.where), r[-18:].hex()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("mount")
    p.add_argument("folder")
    p.add_argument("-n", type=int, default=400, help="exchanges for each row (400)")
    p.add_argument("--child-ms", default="none,mid,0,5,50,500", help="how long a child has the descriptor; mid: it closes it while the message runs")
    p.add_argument("--only", default="", help="kinds, with commas")
    p.add_argument("--plain", action="store_true", help="messages without ids, as an app from before them sends")
    p.add_argument("--threads", type=int, default=8, help="threads of the last part; one lock per control file, as in the app")
    p.add_argument("--at-once", type=int, default=10000, help="exchanges of the last part; 0: leave it out")
    a = p.parse_args()
    mount = a.mount.rstrip("/")
    if not os.path.exists(f"{mount}/.control"):
        print(f"{mount} is not a juicefs mount", file=sys.stderr)
        return 2
    os.makedirs(f"{mount}/{a.folder}", exist_ok=True)
    c = Client(mount, not a.plain)
    try:
        if not a.plain and c.exchange(0, b"", 0) != b"":
            raise Unknown("an answer to message 0")
        k = Kinds(c, a.folder)
    except Unknown as e:
        print(f"this juicefs has no message ids ({e}): try --plain", file=sys.stderr)
        return 2
    kinds = {n[4:]: getattr(k, n) for n in dir(k) if n.startswith("ask_")}
    if a.only:
        kinds = {n: kinds[n] for n in a.only.split(",")}
    bad = 0
    holds = [None if h == "none" else h if h == "mid" else float(h) / 1000 for h in a.child_ms.split(",")]
    print(f"messages {'without' if a.plain else 'with'} ids, {a.n} exchanges per cell (rmr, large: 25): wrong answers + unknown outcomes")
    print(f"{'message':<10}{'file':<13}" + "".join(f"{'no child' if h is None else 'during' if h == 'mid' else f'child {h * 1000:g} ms':>16}" for h in holds))
    for name, ask in kinds.items():
        for file in (".control", ".jmcontrol"):
            row = []
            for h in holds:
                k.start_clean()
                wrong = unknown = 0
                example = ""
                for i in range(min(a.n, 25) if name in ("rmr", "large") else a.n):
                    try:
                        ok, got = ask(i, h, file)
                    except Unknown as e:
                        unknown += 1
                        example = example or f"exchange {i}: unknown {e}"
                        continue
                    except FileNotFoundError:
                        ok, got = False, "said to be made, and it is not there"
                    if not ok:
                        wrong += 1
                        example = example or f"exchange {i}: {got}"
                    if len(c.children) > 200:
                        c.reap(wait=True)
                    c.reap()
                bad += wrong + unknown
                row.append((wrong, unknown, example))
                c.reap(wait=True)
            print(f"{name:<10}{file:<13}" + "".join(f"{f'{w} + {u}':>16}" for w, u, _ in row), flush=True)
            for h, (_, _, example) in zip(holds, row):
                if example:
                    print(f"    child {h}: {example}")
    k.start_clean()
    k.give_back()
    if a.at_once:
        locks = {".control": threading.Lock(), ".jmcontrol": threading.Lock()}
        count = {"right": 0, "wrong": 0, "unknown": 0}
        tally = threading.Lock()

        def work(t):
            first = held = 0  # reserve, then give back: juicefs holds 65,536 numbers at most
            for i in range(a.at_once // a.threads):
                file, n = (".control", ".jmcontrol")[(t + i) % 2], held or 1 + (t + i) % 3
                hold = 0.005 if t == 0 and i % 20 == 0 else None
                body = struct.pack(">QI", first, n) if held else struct.pack(">I", n)
                with locks[file]:
                    try:
                        r = c.exchange(1103 if held else 1101, body, 5 if held else 13, hold, file)
                    except Unknown as e:
                        r = str(e)
                with tally:
                    if isinstance(r, str):
                        what, held = "unknown", 0
                    elif held:
                        what, held = "right" if r == struct.pack(">BI", 0, n) else "wrong", 0
                    elif len(r) == 13 and r[0] == 0 and r[9:] == struct.pack(">I", n) and r[1:9] not in seen:
                        what, held, first = "right", n, struct.unpack(">Q", r[1:9])[0]
                        seen.add(r[1:9])
                    else:
                        what = "wrong"
                    count[what] += 1
                    if what != "right" and len(examples) < 5:
                        examples.append(f"thread {t}, exchange {i} on {file}: {what}: {r if isinstance(r, str) else r.hex()} for {body.hex()}")

        seen, examples = set(), []
        ts = [threading.Thread(target=work, args=(t,)) for t in range(a.threads)]
        start = time.monotonic()
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        c.reap(wait=True)
        print(f"{a.threads} threads at once: {count} in {time.monotonic() - start:.1f} s")
        for e in examples:
            print("    " + e)
        bad += count["wrong"] + count["unknown"]
    print("PASS" if bad == 0 else f"FAIL: {bad} exchanges did not get their own answer")
    return 0 if bad == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
