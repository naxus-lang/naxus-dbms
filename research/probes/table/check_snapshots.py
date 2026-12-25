"""Compare complete old and new table images at APFS publication boundaries."""
from contextlib import contextmanager
import mmap
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from check import ROOT, build, create, eq, fields, read_index, reader

BEFORE = ("clone", "rows", "tail", "sync")
AFTER = ("rename", "done")
MIXED = [(1, 1, 0), (17, 1, 7), (1000, 0, 8), (2000, 1, 62), (3000, 2, 0), (4097, 2, 0)]


@contextmanager
def test_binary(sdk, faults, profile=False, trace=False):
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        for f in ("naxus.toml", "io.c", "publish.h", "wal.h", "checkpoint.h", "trace.h"):
            shutil.copy(ROOT/f, project/f)
        shutil.copytree(ROOT/"src", project/"src")
        build(sdk, project, faults, profile, trace)
        yield project/"out"


def encode(changes):
    return (' '.join(map(str, [len(changes), *(v for entry in changes for v in entry)]))+'\n').encode()


def commit(exe, path, changes, kill=None, status=0):
    env = os.environ.copy()
    env.pop("NT_KILL", None)
    if kill:
        env["NT_KILL"] = kill
        status = -signal.SIGKILL
    wire = changes if isinstance(changes, bytes) else encode(changes)
    proc = sp.run([exe, "edit"], cwd=path, env=env, input=wire, capture_output=True, timeout=120)
    if proc.returncode != status:
        raise RuntimeError((path, kill, status, proc.returncode, proc.stderr[:300]))
    if not status:
        return int(proc.stdout)


def validate(exe, path, n, col, indexed, state, complete=False):
    # Expected qualifying set is derived from the fixture and logical writes.
    scores = {i: i%97 for i in range(1000, n+1, 1000)}
    for key,(published,score) in state.items():
        if published == 1:
            scores[key] = score
        else:
            scores.pop(key, None)
    file = path/"table.bin"
    if indexed:
        eq(read_index(path, n, 1), sorted(scores.items()))
    else:
        eq(file.stat().st_size, 4096+548*n)
    with reader(path, exe) as query:
        for name in ("public", "public-scan"):
            eq(query(name, 0)[1], [sum(scores.values())])
    with file.open("rb") as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as buf:
        eq(struct.unpack_from("<4I", buf), (0x3154424e, n, int(col), 1))
        ids = range(1, n+1) if complete else sorted({1, n, *state})
        for i in ids:
            pos = 4096 + (i-1)*(4 if col else 544)
            row = fields(i)
            if i in state:
                row[2], row[1] = state[i]
            eq([struct.unpack_from("<I",buf,pos+j*(4*n if col else 4))[0]
                for j in range(8)],row)
            body = 4096+32*n+512*(i-1) if col else pos+32
            eq(buf[body:body+512], b"x"*504+f"{i:08}".encode())
            eq(struct.unpack_from("<I",buf,4096+544*n+4*(i-1))[0], i)


def cases(exe, root, faults):
    n = 4097
    count = 0
    for col in (False, True):
        for indexed in (False, True):
            folder = root/f"{col}-{indexed}"
            create(folder, n, 1, col, exe)
            if indexed:
                sp.run([exe, "index"], cwd=folder, check=True)
            live = folder/"table.bin"
            initial = live.read_bytes()
            for invalid in ([(10, 1, 30), (10, 0, 6)], [(100,1,0),(33,0,1)],
                            [(1,1,5),(n+1,0,30)], [(1,3,1)], [(1,1,97)], [(17,2,1)], []):
                commit(exe, folder, invalid, status=6)
                eq(live.read_bytes()==initial, True)
            commit(exe, folder, b'2 1 1 9 15 1', status=2)
            commit(exe, folder, b'1 1 1 9 15 1', status=2)
            eq(live.read_bytes()==initial, True)
            for kill in (BEFORE+AFTER if faults else (None,)):
                live.write_bytes(initial)
                with reader(folder, exe) as old:
                    eq(old("public", 0)[1], [sum(i%97 for i in range(1000,n+1,1000))])
                    commit(exe, folder, MIXED, kill)
                    # Reader holds the original inode through the rename.
                    eq(old("public", 0)[1], [sum(i%97 for i in range(1000,n+1,1000))])
                    eq(old("public-scan", 0)[1], old("public",0)[1])
                    changed = kill not in BEFORE
                    state = {i:(v,s) for i,v,s in MIXED} if changed else {}
                    if not changed:
                        eq(live.read_bytes()==initial, True)
                    validate(exe, folder, n, col, indexed, state, True)
                commit(exe, folder, [(2, 1, 71)])
                state[2] = (1,71)
                validate(exe, folder, n, col, indexed, state, True)
                eq((folder/".table-staging").exists(), False)
                if changed:
                    prior = live.read_bytes()
                    commit(exe, folder, [(3000, 1, 2)], status=6)
                    eq(live.read_bytes()==prior, True)
                count += 1
    print(exe.parent.name, "faults", faults, "cases", count, "OK")


if __name__ == "__main__":
    for faults in (False, True):
        with test_binary(Path(sys.argv[1]), faults) as out:
            for profile in ("debug", "release"):
                with TemporaryDirectory(dir="/private/tmp") as temp:
                    cases(out/profile/"table-probe", Path(temp), faults)
