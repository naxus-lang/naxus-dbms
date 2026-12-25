"""Validate the paired scans and report input retention separately from peak RSS."""
import csv
from itertools import product
from statistics import median

from check import MODES, ROOT, SIZES, check, growth


def read(name):
    with (ROOT/"out"/name).open(newline="") as f:
        return list(csv.DictReader(f))


def report():
    rows = {}
    for row in read("samples.csv"):
        key = int(row["rows"]), row["order"], row["mode"], int(row["attempt"]), int(row["round"])
        check(key in rows, False)
        rows[key] = int(row["ns"])/1e6
        check(rows[key] > 0, True)
    orders = ("sequential", "random")
    check(set(rows), set(product(SIZES, orders, MODES, (1, 2), range(6))))
    memory = {}
    for row in read("memory.csv"):
        n, mode = int(row["rows"]), row["mode"]
        check((n, mode) in memory, False)
        check(int(row["list_growths"]), growth(16*n)+growth(n)+growth((512,768,4096)[MODES.index(mode)]))
        memory[n, mode] = int(row["peak_rss_bytes"])/2**20
        check(memory[n, mode] > 0, True)
    check(set(memory), set(product(SIZES, MODES)))
    print("| 行数 | 順序 | 数値のみ ms | 位置保持 ms | コピー ms | 位置保持の短縮率 | 短縮回数 |")
    print("|---:|---|---:|---:|---:|---:|---:|")
    for n, order in product(SIZES, orders):
        samples = [[rows[n,order,m,a,i] for a in (1,2) for i in range(6)] for m in MODES]
        a,b,c = map(median, samples)
        wins = sum(x < y for x,y in zip(samples[1], samples[2]))
        label = "順次" if order == "sequential" else "無作為"
        print(f"| {n:,} | {label} | {a:.3f} | {b:.3f} | {c:.3f} | {100*(1-b/c):.1f}% | {wins}/12 |")
    print()
    print("| 行数 | 入力 MiB | 順序表 MiB | 数値のみ RSS MiB | 位置保持 RSS MiB | コピー RSS MiB |")
    print("|---:|---:|---:|---:|---:|---:|")
    for n in SIZES:
        rss = " | ".join(f"{memory[n,m]:,.2f}" for m in MODES)
        print(f"| {n:,} | {128*n/2**20:,.2f} | {8*n/2**20:,.2f} | {rss} |")


if __name__ == "__main__":
    report()
