"""M29.1.4. Change one 1-byte value and verify both files outside the timer."""
import argparse
import csv
from itertools import product
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from check import ROOT, pack, require, total

OUT = ROOT/"out"
EXE = OUT/"release/kv-copy"
OPS = ("add", "replace", "delete")
WARM, ROUNDS = 2, 9
# Each starting set excludes the one-byte key ff. Its additional row costs 12 bytes.
BASE = {33: [], 45: [(b"\1", b"x")], 2838: [(bytes([i]), b"") for i in range(255)],
        4102: total(4090), 1048576: total(1048564)}
CONDITIONS = tuple(product(BASE, OPS))


def setup(d, size):
    d.mkdir()
    base = BASE[size]
    require(len(dict(base)) == len(base) and b"\xff" not in dict(base), size)
    small = pack(base)
    full = pack(base+[(b"\xff", b"\x00")])
    updated = pack(base+[(b"\xff", b"\x01")])
    require(len(small) == size-12 and len(full) == len(updated) == size, size)
    require(sum(x != y for x, y in zip(full, updated)) == 1, "one changed byte")
    for name, data in [("small", small), ("full", full), ("key", b"\xff"), ("value", b"\x01")]:
        (d/name).write_bytes(data)
    return {"add": ("small", small, updated), "replace": ("full", full, updated),
            "delete": ("full", full, small)}


def one(d, inputs, op, rss=False, exe=EXE):
    source, old, expected = inputs[op]
    args = [exe, "edit", source, "result", op, "key"]
    if op != "delete":
        args.append("value")
    if rss:
        args = ["/usr/bin/time", "-l", *args]
    wall = time.time_ns()
    start = time.perf_counter_ns()
    p = sp.run(args, cwd=d, capture_output=True, check=True, timeout=30)
    elapsed = time.perf_counter_ns() - start
    require(elapsed > 0 and abs(time.time_ns()-wall-elapsed) <= 10**9, "clock discontinuity")
    require(p.stdout == (op+"\n").encode(), (op, p.stdout[:80]))
    require((d/source).read_bytes() == old and (d/"result").read_bytes() == expected, (op, len(old)))
    (d/"result").unlink()
    if rss:
        match = re.search(rb"(\d+)\s+maximum resident set size", p.stderr)
        require(match is not None, ("RSS", p.stderr[:180]))
        return int(match[1])
    require(not p.stderr, p.stderr[:180])
    return elapsed


def measure():
    with TemporaryDirectory() as tmp:
        ins = {n: setup(Path(tmp)/str(n), n) for n in BASE}
        with (OUT/"edits-timing.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("full_bytes", "op", "attempt", "round", "ns"))
            for a, order in enumerate((CONDITIONS, CONDITIONS[::-1]), 1):
                for i in range(-WARM, ROUNDS):
                    for n, op in order:
                        ns = one(Path(tmp)/str(n), ins[n], op)
                        if i >= 0:
                            writer.writerow((n, op, a, i, ns))
        with (OUT/"edits-rss.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("full_bytes", "op", "rss_bytes"))
            for n, op in CONDITIONS:
                writer.writerow((n, op, one(Path(tmp)/str(n), ins[n], op, True)))


def report():
    times, rss = {}, {}
    with (OUT/"edits-timing.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = int(row["full_bytes"]), row["op"], int(row["attempt"]), int(row["round"])
            require(key not in times and int(row["ns"]) > 0, key)
            times[key] = int(row["ns"])/1e6
    with (OUT/"edits-rss.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            key = int(row["full_bytes"]), row["op"]
            require(key not in rss and int(row["rss_bytes"]) > 0, key)
            rss[key] = int(row["rss_bytes"])/2**20
    require(set(times) == set(product(BASE, OPS, (1, 2), range(ROUNDS))), "timing coverage")
    require(set(rss) == set(CONDITIONS), "RSS coverage")
    print("| 件数 | 対象行あり B | 対象行なし B | 追加 ms | 上書き ms | 削除 ms | ピーク RSS MiB（追加・上書き・削除） |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for n, base in BASE.items():
        cells = [" / ".join(f"{median(times[n,op,a,i] for i in range(ROUNDS)):.3f}"
                            for a in (1, 2)) for op in OPS]
        cells.append("・".join(f"{rss[n,op]:.2f}" for op in OPS))
        print(f"| {len(base)+1} | {n:,} | {n-12:,} | " + " | ".join(cells) + " |")


PAIRS = 12


def compare(sdk):
    # Build a control from a temporary source copy with just reuse disabled.
    # The SDK and the checked-out source stay untouched.
    from check_files import build
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        control = root/"control"
        shutil.copytree(ROOT/"src", control/"src")
        shutil.copyfile(ROOT/"naxus.toml", control/"naxus.toml")
        path = control/"src/kv-edit.nx"
        src = path.read_text()
        condition = "if (length == rows[index].valueSize)"
        require(src.count(condition) == 1, "unexpected equal-size condition")
        path.write_text(src.replace(condition, "if (false)"))
        binaries = {"append": build(sdk, control, "release"), "reuse": build(sdk, ROOT, "release")}
        d = root/"data"
        inputs = setup(d, 1048576)
        with (OUT/"edits-compare.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(("metric", "round", "first", "append", "reuse"))
            for metric in ("ns", "rss_bytes"):
                for i in range(-WARM, PAIRS):
                    order = ("append", "reuse") if i % 2 == 0 else ("reuse", "append")
                    values = {name: one(d, inputs, "replace", metric == "rss_bytes", binaries[name])
                              for name in order}
                    if i >= 0:
                        writer.writerow((metric, i, order[0], values["append"], values["reuse"]))


def compare_report():
    pairs = {}
    with (OUT/"edits-compare.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            i = int(row["round"])
            key = row["metric"], i
            values = int(row["append"]), int(row["reuse"])
            require(key not in pairs and min(values) > 0, key)
            require(row["first"] == ("reuse" if i % 2 else "append"), key)
            pairs[key] = values
    require(set(pairs) == set(product(("ns", "rss_bytes"), range(PAIRS))), "pair coverage")
    print("| 1 MiB、1 バイト上書き | 末尾に追記 | 同じ位置を再利用 | 再利用が小さい回数 |")
    print("|---|---:|---:|---:|")
    for metric, label, scale in [("ns", "時間 ms", 1e6), ("rss_bytes", "ピーク RSS MiB", 2**20)]:
        samples = [pairs[metric, i] for i in range(PAIRS)]
        a, b = map(median, zip(*samples))
        wins = sum(y < x for x, y in samples)
        print(f"| {label} | {a/scale:.3f} | {b/scale:.3f} | {wins}/{PAIRS} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--report", action="store_true")
    mode.add_argument("--compare", type=Path, metavar="SDK", help="compare against appending equal-length values")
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
