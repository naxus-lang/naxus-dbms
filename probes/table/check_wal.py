"""Recovery, visibility and bounded-frame checks on private, disposable tables."""
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from check import create, eq
from check_snapshots import encode, test_binary, MIXED

POINTS = ("log-half", "log-sync", "log-apply", "pages-written", "pages-sync",
          "pages-rename", "pages-dir", "log-reset")
STATS = ("seq", "replayed", "wal_bytes", "dirty", "peak", "checkpoints", "image_bytes", "flush_ns")


class Client:
    def __init__(self, proc):
        self.proc = proc
        self.open_ns, *stats = self.line()
        self.initial = dict(zip(STATS, stats, strict=True), open_ns=self.open_ns)

    def line(self):
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError(("wal process failed", self.proc.poll()))
        return list(map(int, line.split()))

    def call(self, command):
        print(command, file=self.proc.stdin, flush=True)
        fields = self.line()
        if isinstance(command, int) and command % 10 in (2,4,5):
            ns, *values, start = fields
        else:
            *values, ns, start = fields
        return ns, values, start

    def edit(self, changes):
        return self.call("1 " + encode(changes).decode().strip())[0]

    def stats(self):
        return dict(zip(STATS, self.call(8)[1], strict=True))

    def verify(self, state, public, complete=None):
        keys = sorted(state) if complete is None else list(range(1, complete+1))
        for offset in range(0, len(keys), 512):
            chunk = keys[offset:offset+512]
            want = [x for i in chunk for x in state.get(i, (int(i%1000 == 0), i%97))]
            reply = self.call(f"9 {len(chunk)} " + " ".join(map(str, chunk)))
            eq(reply[1], want)
        total = sum(state.get(i, (1, i%97))[1] for i in public)
        eq(self.call(2)[1], [total])
        eq(self.call(7)[1], [sum(p == 2 for p,s in state.values()), len(public), total])


@contextmanager
def client(exe, root, frames=4096):
    env = dict(os.environ, NT_FRAMES=str(frames))
    env.pop("NT_KILL", None)
    with sp.Popen([exe, "wal"], cwd=root, env=env, text=True,
                  stdin=sp.PIPE, stdout=sp.PIPE) as proc:
        try:
            yield Client(proc)
        finally:
            proc.stdin.close()
            eq(proc.wait(timeout=60), 0)


def run(exe, path, wire, code, kill="", mode="wal"):
    result = sp.run([exe, mode], cwd=path, env=dict(os.environ, NT_KILL=kill),
                    input=wire, capture_output=True, timeout=30)
    if result.returncode != code:
        raise ValueError((wire[:100], code, result.returncode, result.stderr[:300]))


def fixture(exe, root, n, column):
    create(root, n, 1, column, exe)
    sp.run([exe, "index"], cwd=root, check=True)


def cases(exe, root, faults):
    tests = 0
    for col in (False, True):
        n = 4097
        for point in (POINTS if faults else ("",)):
            path = root/f"{col}-{point}"
            fixture(exe, path, n, col)
            original = (path/"table.bin").read_bytes()
            # Prior acknowledged record in the same log must survive every kill.
            with client(exe, path) as c:
                c.edit([(2, 1, 72)])
            wire = b"1 "+encode(MIXED)+b"3\n6\n"
            run(exe, path, wire, -signal.SIGKILL if point else 0, point)
            state = {2: (1,72)}
            public = {2,1000,2000,3000,4000}
            if point != "log-half":
                state.update({i:(p,s) for i,p,s in MIXED})
                public = {1,2,17,2000,4000}
            with client(exe, path) as c:
                eq(c.initial["seq"], 1 if point == "log-half" else 2)
                c.verify(state, public, n)
                c.edit([(2,0,32)])
                state[2] = (0,32)
                public.remove(2)
                c.call(3)
                c.call(2)
                c.call(6)
                eq(c.stats()["wal_bytes"], 0)
            with client(exe, path) as c:
                c.verify(state, public, n)
            eq((path/"table.bin").read_bytes() == original, True)
            tests += 1
        if faults:
            continue
        # A valid empty index must remain distinguishable from a missing one.
        path = root/f"empty-{col}"
        fixture(exe, path, n, col)
        with client(exe, path) as c:
            c.edit([(i,0,0) for i in range(1000,n+1,1000)])
            c.call(3)
            c.call(6)
        state = {i:(0,0) for i in range(1000,n+1,1000)}
        with client(exe, path) as c:
            c.verify(state,set(),n)
            c.edit([(1,1,0)])
        with client(exe, path) as c:
            state[1] = (1,0)
            c.verify(state,{1},n)
        # Repeated edits to one page cannot grow the log without bound.
        path = root/f"log-limit-{col}"
        fixture(exe, path, n, col)
        run(exe,path,b"1 1 1 0 12\n"*4096+b"1 1 1 1 21\n",0)
        with client(exe, path) as c:
            eq(c.initial["replayed"],1)
            eq(c.initial["seq"],4097)
            c.verify({1:(1,21)},{1,1000,2000,3000,4000},n)
        path = root/f"limit-{col}"
        fixture(exe, path, 65000, col)
        with client(exe, path, 32) as c:
            run(exe, path, b"", 2)
            c.edit([(1+1024*i, 1, 7) for i in range(32)])
            c.edit([(40000,2,0)])
            eq(c.stats()["checkpoints"], 1)
            eq(c.stats()["peak"], 32)
        state = {1+1024*i:(1,7) for i in range(32)}
        state[40000] = (2,0)
        public = (set(state) | set(range(1000,65001,1000))) - {40000}
        log = path/"table.wal"
        image = path/"table.pages"
        good = log.read_bytes()
        for wire, code in [(b"1 1 1 1", 2), (b"1 0",2), (b"1 33",2),
                           (b"1 1 40000 1 2",8), (b"1 1 1 3 1",8), (b"1 1 1 0 97",8),
                           (b"1 2 1 0 1 1 1 1",8), (b"1 1 65001 0 1",8)]:
            run(exe, path, wire, code)
            eq(log.read_bytes(), good)
        for mode in ("open", "edit"):
            run(exe, path, b"", 2, mode=mode)
        for file in (log, image):
            original = file.read_bytes()
            for bad in (0, len(original)//2, len(original)-1):
                damaged = bytearray(original)
                damaged[bad] ^= 1
                file.write_bytes(damaged)
                run(exe, path, b"", 2)
            file.write_bytes(original)
        with client(exe, path, 32) as c:
            eq(c.initial["replayed"], 1)
            c.verify(state, public, 65000)
    print(exe.parent.name, "faults", faults, "recovery cases", tests, "OK", flush=True)


if __name__ == "__main__":
    for faults in (False, True):
        with test_binary(Path(sys.argv[1]), faults) as build:
            for profile in ("debug", "release"):
                with TemporaryDirectory(dir="/private/tmp") as temp:
                    cases(build/profile/"table-probe", Path(temp), faults)
