"""Validate the complete paired edit comparison and render compact CSV summaries."""
import argparse
import csv
import json
from statistics import median
import sys

from compare_edits import ROOT, OPS, BATCH, ENGINES, REPS, SIZES, SHAPES, SINGLES, operations

SHAPE_NAMES = ("point",)+SHAPES


def check(record):
    n, op, run = record["n"], record["op"], record["run"]
    expected = n + dict(insert=BATCH, update=0, delete=-BATCH)[op]
    if record["verified"] != expected or len(record["points"]) != SINGLES:
        raise ValueError("incomplete point series or final scan")
    if min(record["before"],record["after"]) <= 0:
        raise ValueError("missing store size")
    planned = [(rep, shape) for rep, shape, _ in operations(n,op,run)]
    if [(s["rep"], s["shape"]) for s in record["samples"]] != planned:
        raise ValueError("wrong sample order")
    for point, samples in ((True,record["points"]),(False,record["samples"])):
        for s in samples:
            if not 0 < s["ns"] <= s["wall_ns"]:
                raise ValueError(s)
            if record["engine"] == "nx":
                delta = 1 if point else BATCH
                if s["rows"] != n+dict(insert=delta,update=0,delete=-delta)[op]:
                    raise ValueError("incorrect published row count")
                if not (0 < s["growth"] < s["bytes"] and 0 < s["read_bytes"] <= s["bytes"]):
                    raise ValueError(s)
                if not s["reads"] > 1 or s["head_bytes"] != 32:
                    raise ValueError("invalid path")
            elif not point and op != "insert" and "kv_pkey" not in s["plan"]:
                raise ValueError("inspect plan: "+s["plan"])


def load():
    meta, *records = map(json.loads,(ROOT/"out/edits.jsonl").read_text().splitlines())
    order = [(n,op,run,k) for n in SIZES for run in (1,2)
             for op in (OPS if run==1 else OPS[::-1])
             for k in (ENGINES if run==1 else ENGINES[::-1])]
    if meta["batch"] != BATCH or [(r["n"],r["op"],r["run"],r["engine"]) for r in records] != order:
        raise ValueError("incomplete measurements or order changed")
    for r in records:
        check(r)
    return records


def group(recs, shape):
    if shape == "point":
        samples = [s for r in recs for s in r["points"]]
        expected = SINGLES
    else:
        samples = [s for r in recs for s in r["samples"] if s["shape"] == shape]
        expected = REPS
    if len(samples) != len(recs)*expected:
        raise ValueError("missing sample")
    return samples


def export(records, split):
    writer = csv.writer(sys.stdout,lineterminator="\n")
    writer.writerow(["initial_rows","op","shape","engine","run","samples","median_ms","min_ms",
                     "max_ms","p95_ms","p99_ms","wall_median_ms","reads_median","read_bytes_median",
                     "growth_bytes_median","start_bytes","end_bytes","verified_rows"])
    for n in SIZES:
        for op in OPS:
            for shape in SHAPE_NAMES:
                for engine in ENGINES:
                    for run in ((1,2) if split else (0,)):
                        recs = [r for r in records if r["n"]==n and r["op"]==op and
                                r["engine"]==engine and (not run or r["run"]==run)]
                        samples = group(recs,shape)
                        ns = sorted(s["ns"] for s in samples)
                        tail = [ns[94]/1e6,ns[98]/1e6] if len(ns)==100 else [None,None]
                        row = [n,op,shape,engine,run or "both",len(ns),median(ns)/1e6,ns[0]/1e6,ns[-1]/1e6]
                        row += tail + [median(s["wall_ns"] for s in samples)/1e6]
                        row += [median(s[k] for s in samples) if engine=="nx" else None
                                for k in ("reads","read_bytes","growth")]
                        row += [recs[0][k] if split else None for k in ("before","after")]
                        writer.writerow(row+[recs[0]["verified"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split",action="store_true",help="separate the two independent builds")
    export(load(),parser.parse_args().split)
