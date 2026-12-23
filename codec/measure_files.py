"""End-to-end Release measurements. Includes process startup and explicit close."""
import argparse
import csv
from itertools import product
from pathlib import Path
import re
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from check import ROOT, PAIR, pack, require, total
from check_files import inputs, sizes

OUT = ROOT/"out"
EXE = OUT/"release/kv-copy"
CASES = {21: [], 45: PAIR, 4102: total(4102), 1048576: total(1048576)}
OPS = ("save", "inspect")
WARM = 2
ROUNDS = 9
CONDITIONS = tuple(product(CASES, OPS))


def one(d, n, op, target, sources, memory=False):
    rows = CASES[n]
    args = [EXE, "save", target, *sources[n]] if op == "save" else [EXE, "inspect", "saved"]
    if memory:
        args = ["/usr/bin/time", "-l", *args]
    wall = time.time_ns()
    start = time.perf_counter_ns()
    p = sp.run(args, cwd=d, capture_output=True, check=True, timeout=30)
    elapsed = time.perf_counter_ns() - start
    require(elapsed > 0 and abs(time.time_ns()-wall-elapsed) <= 10**9, "clock discontinuity")
    require(p.stdout == (sizes(rows) if op == "inspect" else b""), ("unexpected response", n, op))
    path = d/(target if op == "save" else "saved")
    require(path.read_bytes() == pack(rows) and path.stat().st_size == n, (n, op, "bytes"))
    if memory:
        match = re.search(rb"(\d+)\s+maximum resident set size", p.stderr)
        require(match is not None, ("RSS", p.stderr[:180]))
        return int(match[1])
    require(not p.stderr, (n, op, p.stderr[:180]))
    return elapsed


def measure():
    sources = {}
    with TemporaryDirectory() as tmp:
        for n, rows in CASES.items():
            d = Path(tmp)/str(n)
            d.mkdir()
            sources[n] = inputs(d, rows)
            one(d, n, "save", "saved", sources)
        with (OUT/"files-timing.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("bytes", "op", "attempt", "round", "ns"))
            for a, order in enumerate((CONDITIONS, CONDITIONS[::-1]), 1):
                for i in range(-WARM, ROUNDS):
                    for n, op in order:
                        ns = one(Path(tmp)/str(n), n, op, f"copy-{a}-{i}", sources)
                        if i >= 0:
                            writer.writerow((n, op, a, i, ns))
        with (OUT/"files-rss.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("bytes", "op", "peak_rss_bytes"))
            for n, op in CONDITIONS:
                rss = one(Path(tmp)/str(n), n, op, "rss", sources, memory=True)
                writer.writerow((n, op, rss))


def report():
    times, rss = {}, {}
    with (OUT/"files-timing.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = int(row["bytes"]), row["op"], int(row["attempt"]), int(row["round"])
            require(key not in times and int(row["ns"]) > 0, key)
            times[key] = int(row["ns"])/1e6
    with (OUT/"files-rss.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = int(row["bytes"]), row["op"]
            require(key not in rss and int(row["peak_rss_bytes"]) > 0, key)
            rss[key] = int(row["peak_rss_bytes"])/2**20
    require(set(times) == set(product(CASES, OPS, (1, 2), range(ROUNDS))), "missing times")
    require(set(rss) == set(CONDITIONS), "missing RSS")
    print("| 件数 | 保存 B | 新規保存 ms | 再読込 ms | 保存 RSS MiB | 再読込 RSS MiB |")
    print("|---:|---:|---:|---:|---:|---:|")
    for n, rows in CASES.items():
        cells = [" / ".join(f"{median(times[n,op,a,i] for i in range(ROUNDS)):.3f}"
                            for a in (1, 2)) for op in OPS]
        cells.extend(f"{rss[n,op]:.2f}" for op in OPS)
        print(f"| {len(rows)} | {n:,} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true")
    if not parser.parse_args().report:
        measure()
    report()
