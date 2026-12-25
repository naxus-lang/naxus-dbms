"""Validate the whole comparison and export per-trial medians or a summary."""
import argparse
import csv
import json
from statistics import median
import sys

from benchmarks.workloads.compare import HERE, ORDERS, REPEATS, SIZES, LAYOUTS

OPS = ("load", "scan", "point", "span", "append")


def samples(r, op):
    if op in ("point", "span"):
        return r[op][1:]  # discard the single warmup
    if op == "scan":
        return r[op]
    return [r[op]]


def validate(records, orders=ORDERS):
    expected = [(n, i, k) for n in SIZES for i, order in enumerate(orders, 1) for k in order]
    if [(r["n"], r["run"], r["engine"]) for r in records] != expected:
        raise ValueError("incomplete comparison or wrong order")
    for r in records:
        n = r["n"]
        if r["verified_after_append"] != n+1000 or r["bytes"] <= 0:
            raise ValueError("missing verification")
        for op in OPS:
            batch = samples(r, op)
            if len(batch) != (REPEATS if op in ("point", "span") else 1):
                raise ValueError(op)
            for x in batch:
                if not 0 < x["ns"] <= x["wall_ns"]:
                    raise ValueError(x)
                if r["engine"] in ("nx", "split"):
                    split = r["engine"] == "split"
                    width = 48 if split else 30
                    rows = dict(point=1022, span=32000, append=n+1000).get(op, n)
                    if x["rows"] != rows or x["leaves"] != ((rows if op == "append" else n)+width-1)//width:
                        raise ValueError(x)
                    if op != "append" and x["bytes"] != r["bytes"]:
                        raise ValueError(x)
                    if op == "scan" and (x["reads"] != x["blocks"]+1+(n if split else 0) or x["read_bytes"] + x["head_bytes"] != r["bytes"]):
                        raise ValueError(x)
                    if x["head_bytes"] != 32 or r["after_bytes"] != r["append"]["bytes"]:
                        raise ValueError("invalid published length")
                    if op == "append" and x["reads"] != r["load"]["levels"]+1:
                        raise ValueError(x)
                elif op in ("scan", "point", "span") and "kv_pkey" not in r[op+"_plan"]:
                    raise ValueError("review the PostgreSQL plan: " + r[op+"_plan"])


def ms(row, op, field="ns"):
    return median(x[field] for x in samples(row, op))/1_000_000


def export(records):
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["rows", "run", "engine"]+[op+"_ms" for op in OPS]+
                    [op+"_wall_ms" for op in OPS]+["bytes", "levels", "leaves", "nodes",
                    "pg_index_bytes", "pg_wal_bytes", "pg_checkpoint_ms", "pg_analyze_ms", "after_bytes"])
    for row in records:
        writer.writerow([row["n"], row["run"], row["engine"]]+
                        [ms(row, op, clock) for clock in ("ns", "wall_ns") for op in OPS]+
                        [row["bytes"]]+[row["load"].get(k) for k in ("levels", "leaves", "blocks")]+
                        [row.get("index"), row.get("wal")]+
                        [ms(row, op) if op in row else None for op in ("checkpoint", "analyze")]+[row["after_bytes"]])


def summary(records):
    for n in SIZES:
        pairs = [[r for r in records if r["n"] == n and r["engine"] == k] for k in ("nx", "pg")]
        print(n, "Naxus / PostgreSQL, median [min,max] ms, PG/NX, median wall ms")
        for op in OPS:
            times = [[ms(r, op) for r in group] for group in pairs]
            a, b = map(median, times)
            print(op, *(f"{median(t):.4f} [{min(t):.3f},{max(t):.3f}]" for t in times),
                  f"{b/a:.3f}x", *(round(median(ms(r, op, "wall_ns") for r in group), 4) for group in pairs))
        nx, pg = pairs
        print("bytes", *[median(r["bytes"] for r in group) for group in pairs],
              "pg WAL", median(r["wal"] for r in pg), "pg checkpoint", median(ms(r, "checkpoint") for r in pg))
        print("nx", nx[0]["load"], "point reads", nx[0]["point"][1]["reads"],
              "append bytes read", nx[0]["append"]["read_bytes"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", action="store_true")
    parser.add_argument("--layouts",action="store_true",help="validate and export the three-way comparison as CSV")
    args = parser.parse_args()
    name = "layouts-comparison.jsonl" if args.layouts else "comparison.jsonl"
    version, *records = map(json.loads, (HERE/"out"/name).read_text().splitlines())
    validate(records, LAYOUTS if args.layouts else ORDERS)
    if args.csv or args.layouts:
        export(records)
    else:
        print(version["postgres"])
        summary(records)
