"""Fixed-width file probe. Run with the same SDK as tools/build/build.py."""
from collections import Counter
from contextlib import contextmanager
import mmap
import os
import random
from pathlib import Path
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
NAMES = ("id", "score", "published", "rev", "author", "tenant", "views", "stamp")
EXE = ROOT/"out/release/table-probe"
TASKS = ("sum", "public", "groups", "span", "points", "update")
COMMANDS = TASKS + ("public-scan", "public-repeat")


def eq(actual, expected):
    if actual != expected:
        raise ValueError((actual, expected))


def build(sdk, project=ROOT, faults=False, profile=False, trace=False):
    nx = sdk.resolve()/"bin/naxus"
    with TemporaryDirectory() as d:
        obj = Path(d)/"io.o"
        defines = ["-DNX_TABLE_FAULTS"] if faults else []
        if trace:
            defines.append("-DNX_TABLE_TRACE")
        if profile:
            defines.append("-DNX_TABLE_PROFILE")
        sp.run(["cc", *defines, "-std=c11", "-D_DARWIN_C_SOURCE", "-O3", "-Wall", "-Wextra",
                "-Werror", "-c", project/"io.c", "-o", obj], check=True)
        sp.run([nx, "check"], cwd=project, check=True)
        for flags in ([], ["--release"]):
            sp.run([nx, "build", *flags, "--link", obj], cwd=project, check=True)


def fields(i, delta=0):
    return [i, i % 97, int(i % 1000 == 0),
            *((i*(c*17+1)+c) % 100003 + delta for c in range(3, 8))]


def keys(n, seed):
    return [(seed + j*7919) % n + 1 for j in range(1024)]


def expected(n, task, seed):
    if task == "sum":
        cycles, tail = divmod(n, 97)
        return [cycles*4656 + tail*(tail+1)//2]
    if task == "public":
        return [sum(i % 97 for i in range(1000, n+1, 1000))]
    if task == "groups":
        published = Counter(i % 97 for i in range(1000, n+1, 1000))
        result = []
        for score in range(97):
            first = score or 97
            count = (n-first)//97 + 1
            result.extend([count, published[score], (first*2+(count-1)*97)*count//2])
        return result
    if task == "span":
        start = seed % (n-999) + 1
        return [sum(i % 97 for i in range(start, start+1000))]
    if task == "points":
        return [sum(sum(fields(i)) for i in keys(n, seed))]
    if task == "update":
        return [1024]
    raise ValueError(task)


def create(path, n, wide, column, exe=EXE):
    path.mkdir()
    sp.run([exe, "create"], cwd=path, check=True,
           env=dict(os.environ, NT_COUNT=str(n), NT_COLUMN=str(int(column)), NT_WIDE=str(int(wide))))
    sp.run([exe, "check"], cwd=path, check=True)
    eq((path/"table.bin").stat().st_size, 4096+n*(36+512*wide))


@contextmanager
def reader(path, exe=EXE):
    with sp.Popen([exe, "open"], cwd=path, stdout=sp.PIPE, stdin=sp.PIPE, text=True) as proc:
        def query(task, seed):
            print(seed*10 + COMMANDS.index(task) + 1, file=proc.stdin, flush=True)
            ns, *values = map(int, proc.stdout.readline().split())
            return ns, values
        try:
            yield query
        finally:
            proc.stdin.close()
            eq(proc.wait(timeout=60), 0)


def verify(path, n, wide, column, changes):
    # Independent physical offsets and values, including boundaries and the
    # unchanged body, after the writer has unmapped and closed the table.
    width = 32 + 512*wide
    with (path/"table.bin").open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as buf:
        eq(struct.unpack_from("<4I", buf), (0x3154424e, n, column, wide))
        for i in sorted({1, n, 1000, n//2, *changes}):
            pos = 4096 + (i-1)*(4 if column else width)
            eq(struct.unpack_from("<I", buf, 4096+n*width+(i-1)*4)[0], i)
            eq([struct.unpack_from("<I", buf, pos+c*(4*n if column else 4))[0]
                for c in range(8)], fields(i, changes.get(i, 0)))
            if wide:
                text = 4096+32*n+(i-1)*512 if column else pos+32
                eq(buf[text:text+512], b"x"*504 + f"{i:08}".encode())


def read_index(path, n, wide):
    with (path/"table.bin").open("rb") as f:
        f.seek(4096 + n*(36+512*wide))
        tail = f.read()
    magic, count, _, version = struct.unpack("<4I", tail[-16:])
    eq((magic, version, len(tail)), (0x5849504e, 1, 16+count*8))
    return list(struct.iter_unpack("<II", tail[:-16]))


def index_tests(root, exe, wide, column):
    n = 4097
    rng = random.Random(2914)
    cases = [set(), {1, n}, set(rng.sample(range(1, n+1), 293)), set(range(1, n+1))]
    for k, members in enumerate(cases):
        path = root/f"index-{column}-{wide}-{k}"
        create(path, n, wide, column, exe)
        file = path/"table.bin"
        # Use entirely different flags and scores, including zero, so an index
        # based on i % 1000 or a cached fixture sum fails this test.
        step, pitch = (4, n*4) if column else (32+wide*512, 4)
        pairs = []
        with file.open("r+b") as stream, mmap.mmap(stream.fileno(), 0) as data:
            for i in range(1, n+1):
                p = 4096 + (i-1)*step
                score = rng.randrange(97) if i != 1 else 0
                struct.pack_into("<I", data, p+pitch, score)
                struct.pack_into("<I", data, p+pitch*2, i in members)
                if i in members:
                    pairs.append((i, score))
        total = sum(s for _, s in pairs)
        with reader(path, exe) as run:
            eq(run("public", 0)[1], [total])
        sp.run([exe, "index"], cwd=path, check=True)
        eq(read_index(path, n, wide), pairs)
        eq(sp.run([exe, "index"], cwd=path).returncode, 5)
        with reader(path, exe) as run:
            eq(run("public", 0)[1], [total])
            eq(run("public-scan", 0)[1], [total])
            eq(run("public-repeat", 17)[1], [total*17])
            eq(run("update", 0)[1], [1024])
        with reader(path, exe) as run:
            eq(run("public", 0)[1], [total])
            eq(run("public-scan", 0)[1], [total])
        eq(read_index(path, n, wide), pairs)
        good = file.read_bytes()
        offset = 4096 + n*(36+512*wide)
        broken = bytearray(good)
        broken[offset] ^= 1
        for image in (broken, good[:-1], good + bytes(1), good[:-4] + bytes(4)):
            file.write_bytes(image)
            eq(sp.run([exe, "open"], cwd=path, stderr=sp.PIPE).returncode, 2)


def tests(exe):
    with TemporaryDirectory() as d:
        for wide in (0, 1):
            for column in (0, 1):
                index_tests(Path(d), exe, wide, column)
                path = Path(d)/f"{column}-{wide}"
                n = 4096
                create(path, n, wide, column, exe)
                for indexed in (False, True):
                    if indexed:
                        sp.run([exe, "index"], cwd=path, check=True)
                    for seed in (0, n-1000):
                        with reader(path, exe) as run:
                            for task in TASKS[:-1]:
                                eq(run(task, seed)[1], expected(n, task, seed))
                # Isolate field corruption before applying intentional mutations.
                file = path/"table.bin"
                with file.open("r+b") as stream:
                    stream.seek(4096)
                    stream.write(bytes(4))
                eq(sp.run([exe, "check"], cwd=path).returncode, 4)
                with file.open("r+b") as stream:
                    stream.seek(4096)
                    stream.write(struct.pack("<I", 1))
                sp.run([exe, "check"], cwd=path, check=True)
                with reader(path, exe) as run:
                    for seed in (0, 0, 100):
                        eq(run("update", seed)[1], [1024])
                verify(path, n, wide, column, Counter(keys(n, 0)*2 + keys(n, 100)))
                # Truncation and unsupported metadata must fail before mapping.
                with file.open("r+b") as stream:
                    stream.truncate(4096)
                eq(sp.run([exe, "open"], cwd=path, stderr=sp.PIPE).returncode, 2)
                file.write_bytes(bytes(16))
                eq(sp.run([exe, "open"], cwd=path, stderr=sp.PIPE).returncode, 2)
    print(exe, "OK")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
    tests(ROOT/"out/debug/table-probe")
    tests(EXE)
