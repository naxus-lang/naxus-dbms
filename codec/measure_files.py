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
PAIRS = 12


def one(d, n, op, target, sources, memory=False, exe=EXE):
    rows = CASES[n]
    args = [exe, "save", target, *sources[n]] if op == "save" else [exe, "inspect", "saved"]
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


def compare(baseline):
    require(not baseline.samefile(EXE), "specify a separate baseline binary")
    n = 1048576
    with TemporaryDirectory() as tmp, (OUT/"files-compare.csv").open("w", newline="") as f:
        d = Path(tmp)
        sources = {n: inputs(d, CASES[n])}
        one(d, n, "save", "saved", sources)
        writer = csv.writer(f)
        writer.writerow(("op", "round", "first", "before_ns", "after_ns"))
        for i in range(-WARM, PAIRS):
            for op in (OPS if (i//2)%2 == 0 else OPS[::-1]):
                elapsed = {}
                order = [("before", baseline), ("after", EXE)]
                if i % 2:
                    order.reverse()
                for name, exe in order:
                    elapsed[name] = one(d, n, op, f"{name}-{i}", sources, exe=exe)
                if i >= 0:
                    writer.writerow((op, i, order[0][0], elapsed["before"], elapsed["after"]))


def compare_report():
    pairs = {}
    with (OUT/"files-compare.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = row["op"], int(row["round"])
            values = int(row["before_ns"])/1e6, int(row["after_ns"])/1e6
            require(key not in pairs and min(values) > 0, key)
            require(row["first"] == ("after" if key[1] % 2 else "before"), key)
            pairs[key] = values
    require(set(pairs) == set(product(OPS, range(PAIRS))), "missing comparison")
    print("| 1 MiB の操作 | 変更前 ms | 変更後 ms | 短縮率 | 変更後が短い回数 |")
    print("|---|---:|---:|---:|---:|")
    for op, label in zip(OPS, ("新規保存", "再読込")):
        samples = [pairs[op, i] for i in range(PAIRS)]
        a, b = map(median, zip(*samples))
        wins = sum(y < x for x, y in samples)
        print(f"| {label} | {a:.3f} | {b:.3f} | {100*(1-b/a):.1f}% | {wins}/{PAIRS} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--report", action="store_true")
    mode.add_argument("--compare", type=Path, help="compare a baseline Release executable against this build")
    mode.add_argument("--compare-report", action="store_true")
    args = parser.parse_args()
    if args.compare or args.compare_report:
        if args.compare:
            compare(args.compare.resolve())
        compare_report()
    else:
        if not args.report:
            measure()
        report()
