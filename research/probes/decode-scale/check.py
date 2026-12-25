"""Fixed-stride Native COPY tuple probe. Run with python3 -B check.py SDK."""
import csv
import os
from pathlib import Path
import pty
import re
from select import select
from statistics import median
import struct
import subprocess as sp
import sys
import time

ROOT = Path(__file__).resolve().parent
MODES = ("numbers", "view", "owned")
SIZES = (100_000, 1_000_000, 10_000_000)


def expected(n):
    cycles, tail = divmod(n, 97)
    return n*(n+1)//2 + 3*(cycles*sum(range(97)) + tail*(tail+1)//2)


def check(value, want):
    if value != want:
        raise ValueError((value, want))


def fixture():
    for i in [1, 32768, 65535, 65536, *SIZES]:
        body = struct.pack(">H13Q", i & 65535, *(i*65537+k for k in range(3, 16)))
        row = struct.pack(">hiiiii", 3, 4, i, 4, i % 97, len(body)) + body
        words = [3 << 48 | 4 << 16 | i >> 16, (i & 65535) << 48 | 4 << 16,
                 (i % 97) << 48 | 106 << 16 | (i & 65535)]
        check(struct.pack(">16Q", *words, *(i*65537+k for k in range(3, 16))), row)


def bench(exe, n, attempt):
    master, slave = pty.openpty()
    with os.fdopen(master, "rb", buffering=0) as stream, os.fdopen(slave, "wb") as writer:
        def line():
            if not select([stream], [], [], 150)[0]:
                raise TimeoutError("no timing marker")
            return stream.readline().strip()

        with sp.Popen([exe, str(n), "bench"], stdout=writer) as proc:
            try:
                for kind in ("sequential", "random"):
                    for _ in MODES:
                        check(int(line()), expected(n))
                    for s in range(8):
                        for j in range(3):
                            m = (s+j) % 3
                            mode = MODES[m if s % 2 == 0 else 2-m]
                            check(line(), b"begin")
                            wall = time.time_ns()
                            start = time.perf_counter_ns()
                            got = int(line())
                            elapsed = time.perf_counter_ns() - start
                            if elapsed <= 0 or abs(time.time_ns()-wall-elapsed) > 1_000_000_000:
                                raise ValueError("clock discontinuity")
                            check(got, expected(n))
                            if s >= 2:
                                yield attempt, n, kind, mode, s-2, elapsed
                check(proc.wait(timeout=20), 0)
                check(select([stream], [], [], 0)[0], [])
            finally:
                if proc.poll() is None:
                    proc.kill()


def growth(n):
    # Model for the pinned SDK's contiguous list_value_push (8 slots, doubles).
    return max(1, (n-1).bit_length()-2)


def main():
    cli = Path(sys.argv[1]).resolve() / "bin/naxus"
    fixture()
    for flags, profile in [([], "debug"), (["--release"], "release")]:
        sp.run([cli, "build", *flags], check=True, cwd=ROOT)
        exe = ROOT/"out"/profile/"decode-scale"
        out = sp.check_output([exe, "check", "all"], text=True, timeout=30)
        check(list(map(int, out.splitlines())), [expected(65537)]*6)
        print(profile, "checksum, reuse and rejection OK", flush=True)
    if "--bench" not in sys.argv:
        return
    rows = []
    with (ROOT/"out/samples.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow("attempt rows order mode round ns".split())
        for a, sizes in enumerate((SIZES, SIZES[::-1]), 1):
            for n in sizes:
                block = list(bench(exe, n, a))
                check(len(block), 36)
                writer.writerows(block)
                f.flush()
                rows.extend(block)
                print("measured", a, n, flush=True)
    with (ROOT/"out/memory.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow("rows mode peak_rss_bytes list_growths".split())
        for n in SIZES:
            for mode, slots in zip(MODES, (512, 768, 4096)):
                p = sp.run(["/usr/bin/time", "-l", exe, str(n), mode], timeout=180,
                           check=True, text=True, capture_output=True)
                check(list(map(int, p.stdout.splitlines())), [expected(n)]*2)
                rss = int(re.search(r"(\d+)\s+maximum resident set size", p.stderr)[1])
                writer.writerow((n, mode, rss, growth(n*16)+growth(n)+growth(slots)))
                print(n, mode, "peak bytes", rss, flush=True)
    for n in SIZES:
        for kind in ("sequential", "random"):
            print(n, kind, *(round(median(r[-1] for r in rows if r[1:4] == (n, kind, m))/1e6, 3)
                             for m in MODES))


if __name__ == "__main__":
    main()
