"""Aggregate complete, paired Native runs. Pass the numeric run ID printed by check.py."""
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median
import sys

from check import MODES, REPS, ROOT, check, encode, fixtures


def read(kind, label, attempt):
    with (ROOT/"out"/f"{kind}-{label}-{attempt}.csv").open(newline="") as f:
        yield from csv.DictReader(f)


def report(label):
    inputs = {k: v for k, v in fixtures() if "-" in k or k in ("zero", "max_body")}
    times = {}
    rss = defaultdict(list)
    for attempt in (1, 2):
        for row in read("samples", label, attempt):
            name, mode, i = row["case"], row["mode"], int(row["round"])
            key = name, mode, attempt, i
            check(mode in MODES and 0 <= i < 12 and key not in times, key)
            data = inputs[name]
            length = len(encode(data))
            payload = sum(len(b) for _, _, b in data)
            copied = payload if mode == "owned" else 0
            expected = [len(data), length, payload, length - payload + copied, copied, REPS]
            fields = "rows input_bytes body_bytes logical_read_bytes copied_body_bytes reps".split()
            check([int(row[k]) for k in fields] == expected, key)
            ns = int(row["elapsed_ns"]) / REPS
            check(ns == float(row["ns_per_batch"]) and ns > 0, key)
            times[key] = ns
        for row in read("rss", label, attempt):
            name, mode = row["case"], row["mode"]
            value = int(row["peak_rss_bytes"])
            check(name in inputs and mode in MODES and value > 0, "invalid RSS")
            rss[name, mode, attempt].append(value)
    check(len(times) == len(inputs)*3*2*12, "missing samples")
    print("| 条件 | 入力 B | 本文 B | 数値のみ ns | 位置保持 ns | コピー ns | コピー / 数値 | 数値が速い周回 |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name, data in inputs.items():
        values = [[times[name, mode, a, i] for a in (1, 2) for i in range(12)] for mode in MODES]
        numbers, view, owned = map(median, values)
        wins = sum(x < y for x, y in zip(values[0], values[2]))
        print(f"| {name} | {len(encode(data)):,} | {sum(len(b) for _, _, b in data):,} "
              f"| {numbers:.2f} | {view:.2f} | {owned:.2f} | {owned/numbers:.2f} | {wins}/24 |")
    print()
    for mode in MODES:
        groups = [rss[name, mode, a] for name in inputs for a in (1, 2)]
        check(all(len(g) == 3 for g in groups), "incomplete RSS")
        values = [v for group in groups for v in group]
        print(f"- {mode} のピーク RSS は中央値 {median(values)/1024:,.0f} KiB "
              f"（{min(values)/1024:,.0f}〜{max(values)/1024:,.0f} KiB）でした。")


if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdigit():
        raise SystemExit("usage: python3 -B research/probes/decode/report.py RUN_ID")
    report(sys.argv[1])
