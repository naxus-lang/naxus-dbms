"""Measure verified Release conversions on macOS, excluding file I/O and launch."""
import argparse
import csv
from itertools import product
import os
from pathlib import Path
import pty
import re
from select import select
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from check import EMPTY, KNOWN, ROOT, pack, require, total

MODES = ("encode", "view", "owned")
CASES = (EMPTY, KNOWN, pack(total(4102)), pack(total(1048576)))
EXE = ROOT/"out/release/kv-copy"
OUT = ROOT/"out"


def repetitions(size, mode):
    if mode == "view" or size < 1024:
        return 10000
    return 200 if size < 65536 else 4


def sample(d, size, mode):
    reps = repetitions(size, mode)
    master, slave = pty.openpty()
    with os.fdopen(master, "rb", buffering=0) as stream, os.fdopen(slave, "wb") as sink:
        def line():
            if not select([stream], [], [], 90)[0]:
                raise TimeoutError("no timing marker")
            return stream.readline().strip()

        with sp.Popen([EXE, "bench-"+mode], stdout=sink, cwd=d) as proc:
            try:
                require(int(line()) == reps, "repetitions")
                samples = []
                for i in range(8):
                    require(line() == b"begin", "start")
                    wall = time.time_ns()
                    start = time.perf_counter_ns()
                    marker = line()
                    duration = time.perf_counter_ns()-start
                    require(duration > 0 and abs(time.time_ns()-wall-duration) <= 10**9, "clock")
                    require(int(marker) == size*reps, "byte count")
                    if i >= 2:
                        samples.append(duration)
                require(proc.wait(timeout=20) == 0, "exit")
                require(not select([stream], [], [], 0)[0], "extra output")
                return samples
            finally:
                if proc.poll() is None:
                    proc.kill()


def rss(d, size, mode):
    p = sp.run(["/usr/bin/time", "-l", EXE, "bench-"+mode], cwd=d,
               capture_output=True, check=True, timeout=120, text=True)
    reps = repetitions(size, mode)
    require(p.stdout.splitlines() == [str(reps)]+["begin", str(reps*size)]*8, "RSS byte counts")
    return int(re.search(r"(\d+)\s+maximum resident set size", p.stderr)[1])


def measure():
    with TemporaryDirectory() as d, (OUT/"timing.csv").open("w", newline="") as f:
        data = Path(d)/"input.bin"
        writer = csv.writer(f)
        writer.writerow(("attempt", "bytes", "mode", "round", "repetitions", "ns"))
        cases = list(product(CASES, MODES))
        for a, order in enumerate((cases, cases[::-1]), 1):
            for wire, mode in order:
                data.write_bytes(wire)
                n = len(wire)
                for i, ns in enumerate(sample(d, n, mode)):
                    writer.writerow((a, n, mode, i, repetitions(n, mode), ns))
                f.flush()
    with TemporaryDirectory() as d, (OUT/"rss.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("bytes", "mode", "peak_rss_bytes"))
        for wire, mode in cases:
            (Path(d)/"input.bin").write_bytes(wire)
            writer.writerow((len(wire), mode, rss(d, len(wire), mode)))


def report():
    times, memory = {}, {}
    with (OUT/"timing.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            n, mode = int(row["bytes"]), row["mode"]
            key = n, mode, int(row["attempt"]), int(row["round"])
            reps = int(row["repetitions"])
            require(key not in times and reps == repetitions(n, mode) and int(row["ns"]) > 0, key)
            times[key] = int(row["ns"])/reps/1000
    with (OUT/"rss.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = int(row["bytes"]), row["mode"]
            require(key not in memory and int(row["peak_rss_bytes"]) > 0, key)
            memory[key] = int(row["peak_rss_bytes"])/2**20
    sizes = list(map(len, CASES))
    require(set(times) == set(product(sizes, MODES, (1, 2), range(6))), "incomplete timing")
    require(set(memory) == set(product(sizes, MODES)), "incomplete RSS")
    print("| 入力 B | 符号化 µs | 復号・位置保持 µs | 復号・全値コピー µs |")
    print("|---:|---:|---:|---:|")
    for n in sizes:
        cells = [" / ".join(f"{median(times[n,m,a,i] for i in range(6)):,.3f}" for a in (1, 2)) for m in MODES]
        print(f"| {n:,} | " + " | ".join(cells) + " |")
    print()
    print("| 入力 B | 符号化 RSS MiB | 復号・位置保持 RSS MiB | 復号・全値コピー RSS MiB |")
    print("|---:|---:|---:|---:|")
    for n in sizes:
        print(f"| {n:,} | " + " | ".join(f"{memory[n,m]:.2f}" for m in MODES) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true", help="use the existing CSV files")
    if not parser.parse_args().report:
        measure()
    report()
