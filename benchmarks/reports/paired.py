"""Reproduce the two-trial tables for the layout and write-cost studies."""
import json
from pathlib import Path
from statistics import median
import sys

from reports.decisions import latency
from reports.render import require
from reports.study import excluded_rounds, render
from workloads import mixed, writecost as cost
from workloads.common import rotate


def pair(values):
    return " / ".join(values)


def table(header, rows):
    yield "| " + " | ".join(header) + " |"
    yield "|" + "---|" + "---:|" * (len(header) - 1)
    for row in rows:
        yield "| " + " | ".join(map(str, row)) + " |"
    yield ""


def layouts(trials):
    labels = dict(numbers="数値", detail="本文付き", mixed="集計混在", analytics="集計のみ")
    for ratio, shape in mixed.CASES:
        times = {name: [[b["elapsed_ns"]/1e6 for b in d["engines"][name]["samples"][f"{ratio}_{shape}"]]
                        for d in trials] for name in mixed.ENGINES}
        wins = sum(x < y for a, b in zip(times["row"], times["split"]) for x, y in zip(a, b))
        cells = [pair(f"{median(t):.2f}" for t in times[k]) for k in mixed.ENGINES]
        yield [f"{ratio}%", labels[shape], *cells, f"{wins}/{mixed.ROUNDS * len(trials)}"]


def rate(blocks):
    return f'{median(cost.COUNT*1e9/b["elapsed_ns"] for b in blocks):,.0f}'


def io(blocks):
    return f'{sum(b["io_bytes"] for b in blocks)/len(blocks)/cost.COUNT/cost.WIDTH:.2f}'


def costs(trials):
    require(not trials[0].get("reverse", False) and trials[1]["reverse"], "通常順と逆順を指定してください")
    names = dict(pg="PostgreSQL", mysql="InnoDB", rocks="RocksDB")
    perf, writes, duration, capacity = [], [], [], []
    for name, title in names.items():
        engines = [d["engines"][name] for d in trials]
        last = [rotate(cost.BATCHES, cost.ROUNDS-1+i)[-1] for i in range(2)]
        sizes = [e["samples"][str(b)][-1]["capacity"] for e, b in zip(engines, last)]
        capacity.append([title, pair(f'{e["initial_size"]/2**20:.2f}' for e in engines),
                         pair(f"{size/2**20:.2f}" for size in sizes)])
        for batch in cost.BATCHES:
            blocks = [e["samples"][str(batch)] for e in engines]
            tails = [latency(t, cost.COUNT//batch)[2] for t in blocks]
            reads = [pair(f"{median(n for b in t for n in b[key])/1000:.2f}" for t in blocks)
                     for key in ("get_ns", "range_ns")]
            perf.append([title, batch, pair(rate(t) for t in blocks), pair(f"{x:.3f}" for x in tails), *reads])
            logs = [sum(b["counters"]["log"] for b in t)/len(t)/cost.COUNT/cost.WIDTH for t in blocks]
            writes.append([title, batch, pair(io(t) for t in blocks), io(blocks[0]+blocks[1]),
                           pair(f"{x:.2f}" for x in logs)])
            half = cost.ROUNDS//2
            duration.append([title, batch, pair(rate(t[:half]) for t in blocks), pair(rate(t[half:]) for t in blocks)])
    yield from table(["製品", "確定件数", "更新件/秒", "確定 p99 ms", "1 件 µs", "連続 64 件 µs"], perf)
    yield from table(["製品", "確定件数", "書込倍率", "両試行の書込倍率", "ログ倍率"], writes)
    yield from table(["製品", "確定件数", "前半の更新件/秒", "後半の更新件/秒"], duration)
    yield from table(["製品", "初期 MiB", "終了時 MiB"], capacity)


def compare(a, b):
    require(a["mode"] == b["mode"] and a["mode"] in ("mixed", "writecost"), "試験が異なります")
    require(a["marks_ns"] != b["marks_ns"], "同一の測定です")
    for d in (a, b):
        require(not excluded_rounds(d["marks_ns"], d["warmup"], d["rounds"]), "再測定が必要です")
        render(d)  # Validate counts and timings before pairing samples.
    for name, engine in a["engines"].items():
        require(engine["settings"] == b["engines"][name]["settings"], "測定設定が一致しません")
    if a["mode"] == "mixed":
        yield from table(["読取率", "読み方", "PostgreSQL 同居", "PostgreSQL 分離", "DuckDB", "同居が短い周回"],
                         layouts([a, b]))
    else:
        yield from costs([a, b])


if __name__ == "__main__":
    first, second = sys.argv[1:]
    print("\n".join(compare(json.loads(Path(first).read_text()), json.loads(Path(second).read_text()))))
