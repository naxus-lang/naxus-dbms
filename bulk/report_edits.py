"""Validate the complete paired edit comparison and render compact CSV summaries."""
import argparse
import csv
import json
from statistics import median
import sys

from compare_edits import ROOT, OPS, BATCH, ENGINES, REPS, SIZES, SHAPES, SINGLES, SERIES, continuous, operations

SHAPE_NAMES = ("point",)+SHAPES


def check(record, series=False):
    n, op, run = record["n"], record["op"], record["run"]
    expected = n + dict(insert=BATCH, update=0, delete=-BATCH)[op]*(SERIES if series else 1)
    if record["verified"] != expected or len(record["points"]) != (0 if series else SINGLES):
        raise ValueError("incomplete point series or final scan")
    if min(record["before"],record["after"]) <= 0:
        raise ValueError("missing store size")
    inputs = continuous if series else operations
    planned = [(rep, shape) for rep, shape, _ in inputs(n,op,run)]
    if [(s["rep"], s["shape"]) for s in record["samples"]] != planned:
        raise ValueError("wrong sample order")
    for point, samples in ((True,record["points"]),(False,record["samples"])):
        for i, s in enumerate(samples,1):
            if not 0 < s["ns"] <= s["wall_ns"]:
                raise ValueError(s)
            if record["engine"] == "nx":
                delta = 1 if point else BATCH*(i if series else 1)
                if s["rows"] != n+dict(insert=delta,update=0,delete=-delta)[op]:
                    raise ValueError("incorrect published row count")
                if not (0 < s["growth"] < s["bytes"] and 0 < s["read_bytes"] <= s["bytes"]):
                    raise ValueError(s)
                if not s["reads"] > 1 or s["head_bytes"] != 32:
                    raise ValueError("invalid path")
            elif not point and op != "insert" and "kv_pkey" not in s["plan"]:
                raise ValueError("inspect plan: "+s["plan"])


def load(split_values=False, series=False):
    name = "split-edits" if split_values else "edits"
    path = ROOT/"out"/(name + ("-series.jsonl" if series else ".jsonl"))
    meta, *records = map(json.loads,path.read_text().splitlines())
    if meta.get("series",False) != series or meta.get("split_values",False) != split_values:
        raise ValueError("wrong storage format")
    order = [(n,op,run,k) for n in SIZES for run in (1,2)
             for op in (OPS if run==1 else OPS[::-1])
             for k in (ENGINES if run==1 else ENGINES[::-1])]
    if meta["batch"] != BATCH or [(r["n"],r["op"],r["run"],r["engine"]) for r in records] != order:
        raise ValueError("incomplete measurements or order changed")
    for r in records:
        check(r, series)
        if split_values:
            if not 0 < r["scan"]["ns"] <= r["scan"]["wall_ns"]:
                raise ValueError("missing verified scan")
            if r["engine"] == "nx":
                scan = r["scan"]
                if scan["reads"] != scan["blocks"]+1+r["verified"] or scan["rows"] != r["verified"]:
                    raise ValueError("expected separate payload lookups")
    return records


def group(recs, shape, series=False):
    if shape == "point":
        samples = [s for r in recs for s in r["points"]]
        expected = SINGLES
    else:
        samples = [s for r in recs for s in r["samples"] if s["shape"] == shape]
        expected = SERIES if series else REPS
    if len(samples) != len(recs)*expected:
        raise ValueError("missing sample")
    return samples


def export(records, split, series=False):
    writer = csv.writer(sys.stdout,lineterminator="\n")
    writer.writerow(["initial_rows","op","shape","engine","run","samples","median_ms","min_ms",
                     "max_ms","p95_ms","p99_ms","wall_median_ms","reads_median","read_bytes_median",
                     "growth_bytes_median","start_bytes","end_bytes","verified_rows"])
    for n in SIZES:
        for op in OPS:
            for shape in (("spread",) if series else SHAPE_NAMES):
                for engine in ENGINES:
                    for run in ((1,2) if split else (0,)):
                        recs = [r for r in records if r["n"]==n and r["op"]==op and
                                r["engine"]==engine and (not run or r["run"]==run)]
                        samples = group(recs,shape,series)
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
    parser.add_argument("--split-values",action="store_true",help="read the split-index comparison")
    parser.add_argument("--series",action="store_true",help="use the continuous spread comparison")
    args = parser.parse_args()
    export(load(args.split_values,args.series),args.split,args.series)
