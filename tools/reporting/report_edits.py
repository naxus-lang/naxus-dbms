"""Validate the complete paired edit comparison and render compact CSV summaries."""
import argparse
import csv
import json
from statistics import median
import sys

from benchmarks.workloads.compare_edits import ROOT, OPS, BATCH, ENGINES, COMPARISON, REPS, SIZES, SHAPES, SINGLES, SERIES, continuous, operations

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
    reuse = record["engine"] == "reuse"
    previous = record["before"]
    head = 84
    free = 0
    for point, samples in ((True,record["points"]),(False,record["samples"])):
        for i, s in enumerate(samples,1):
            if not 0 < s["ns"] <= s["wall_ns"]:
                raise ValueError(s)
            if record["engine"] in ("nx","reuse"):
                delta = 1 if point else BATCH*(i if series else 1)
                if s["rows"] != n+dict(insert=delta,update=0,delete=-delta)[op]:
                    raise ValueError("incorrect published row count")
                if not (s["reads"] > 1 and 0 < s["read_bytes"] <= s["bytes"]):
                    raise ValueError("invalid path")
                if "commit_ns" in s:
                    if len(s["commit_ns"])!=6 or min(s["commit_ns"])<0 or sum(s["commit_ns"])>s["ns"]:
                        raise ValueError("commit clocks")
                if reuse:
                    if s["head_bytes"] < 84 or (s["head_bytes"]-84)%16 or s["pinned"]:
                        raise ValueError("unexpected free map or concurrent reader")
                    if series:
                        free += s["retired"]+s["slack"]-s["reused"]
                        if free != s["free_bytes"] or previous+s["growth"] != s["bytes"]:
                            raise ValueError("free map or physical size accounting")
                        if s["growth"] != s["added"] + s["head_bytes"] - head:
                            raise ValueError("growth does not match extents and publication")
                        head = s["head_bytes"]
                        previous = s["bytes"]
                    if s["slack"] > s["added"]+s["reused"]:
                        raise ValueError("invalid group padding")
                elif not 0 < s["growth"] < s["bytes"] or s["head_bytes"] != 32:
                    raise ValueError(s)
            elif not point and op != "insert" and "kv_pkey" not in s["plan"]:
                raise ValueError("inspect plan: "+s["plan"])


    if reuse and series and previous != record["after"]:
        raise ValueError("mismatched store after last batch")


def load(split_values=False, series=False, reuse=False):
    engines = COMPARISON if reuse else ENGINES
    name = "reuse-edits" if reuse else ("split-edits" if split_values else "edits")
    path = ROOT/"out"/(name + ("-series.jsonl" if series else ".jsonl"))
    meta, *records = map(json.loads,path.read_text().splitlines())
    if meta.get("reuse",False) != reuse:
        raise ValueError("wrong comparison group")
    if meta.get("series",False) != series or meta.get("split_values",False) != split_values:
        raise ValueError("wrong storage format")
    order = [(n,op,run,k) for n in SIZES for run in (1,2)
             for op in (OPS if run==1 else OPS[::-1])
             for k in (engines if run==1 else engines[::-1])]
    if meta["batch"] != BATCH or [(r["n"],r["op"],r["run"],r["engine"]) for r in records] != order:
        raise ValueError("incomplete measurements or order changed")
    for r in records:
        check(r, series)
        if split_values:
            if not 0 < r["scan"]["ns"] <= r["scan"]["wall_ns"]:
                raise ValueError("missing verified scan")
            if r["engine"] in ("nx","reuse"):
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


def export(records, split, series=False, reuse=False):
    writer = csv.writer(sys.stdout,lineterminator="\n")
    writer.writerow(["initial_rows","op","shape","engine","run","samples","median_ms","min_ms",
                     "max_ms","p95_ms","p99_ms","wall_median_ms","reads_median","read_bytes_median",
                     "growth_bytes_median","start_bytes","end_bytes","verified_rows"])
    for n in SIZES:
        for op in OPS:
            for shape in (("spread",) if series else SHAPE_NAMES):
                for engine in (COMPARISON if reuse else ENGINES):
                    for run in ((1,2) if split else (0,)):
                        recs = [r for r in records if r["n"]==n and r["op"]==op and
                                r["engine"]==engine and (not run or r["run"]==run)]
                        samples = group(recs,shape,series)
                        ns = sorted(s["ns"] for s in samples)
                        tail = [ns[94]/1e6,ns[98]/1e6] if len(ns)==100 else [None,None]
                        row = [n,op,shape,engine,run or "both",len(ns),median(ns)/1e6,ns[0]/1e6,ns[-1]/1e6]
                        row += tail + [median(s["wall_ns"] for s in samples)/1e6]
                        row += [median(s[k] for s in samples) if engine!="pg" else None
                                for k in ("reads","read_bytes","growth")]
                        row += [recs[0][k] if split else None for k in ("before","after")]
                        writer.writerow(row+[recs[0]["verified"]])


def slow_transactions():
    # Keep every sample in the main summaries. This additional extract lets
    # us inspect clusters of long waits, including those below the maximum.
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["test", "initial_rows", "op", "engine", "run", "shape", "ordinal",
                  "total_ms", "before_flush_ms", "flush_ms", "file_sync_ms", "head_ms",
                  "dir_before_ms", "rename_ms", "dir_after_ms"])
    for series in (False, True):
        for r in load(split_values=True, series=series, reuse=True):
            for i, sample in enumerate(r["points"]+r["samples"], 1):
                if sample["ns"] < 50_000_000:
                    continue
                row = ["series" if series else "normal", r["n"], r["op"], r["engine"], r["run"],
                       sample.get("shape", "point"), i, sample["ns"]/1e6]
                if r["engine"] == "pg":
                    row += [None]*7
                else:
                    phases = sample["commit_ns"]
                    row += [(sample["ns"]-sum(phases))/1e6] + [t/1e6 for t in phases]
                out.writerow(row)


def commit_report(records, split):
    if not split:
        out = csv.writer(sys.stdout, lineterminator="\n")
        phases = ("commit", "flush", "file_sync", "head", "dir_before", "rename", "dir_after")
        out.writerow(["initial_rows", "op", "engine", "samples"] +
                     [f"{p}_{q}_ms" for p in phases for q in ("median", "p95", "p99", "max")])
        for n in SIZES:
            for op in OPS:
                for engine in ("nx", "reuse"):
                    recs = [r for r in records if (r["n"],r["op"],r["engine"]) == (n,op,engine)]
                    samples = group(recs, "spread", series=True)
                    times = [s["commit_ns"] for s in samples]
                    if len(times) != 100:
                        raise ValueError("need 100 transactions for p99")
                    row = [n, op, engine, len(times)]
                    for col in (map(sum,times), *zip(*times)):
                        ns = sorted(col)
                        row.extend(t/1e6 for t in (median(ns), ns[94], ns[98], ns[-1]))
                    out.writerow(row)
        return
    # Separate the two orders. Report the phases of one actual slowest
    # transaction, not a sum of independently selected percentiles.
    out = csv.writer(sys.stdout,lineterminator="\n")
    out.writerow(["initial_rows","op","engine","run","start_bytes","end_bytes","change_bytes",
                  "retired","reserved_again","group_slack","ending_free","ending_head",
                  "commit_median_ms","commit_max_ms","slowest_transaction","slowest_ms",
                  "before_flush_ms","flush_ms","file_sync_ms","head_ms","dir_before_ms",
                  "rename_ms","dir_after_ms","scan_ms","verified_rows"])
    for r in records:
        samples = r["samples"]
        row = [r["n"], r["op"], r["engine"], r["run"], r["before"], r["after"], r["after"]-r["before"]]
        if r["engine"] == "pg":
            row += [None]*16
        else:
            row += [sum(t[k] for t in samples) for k in ("retired","reused","slack")]
            row += [samples[-1][k] for k in ("free_bytes","head_bytes")]
            times = [sum(t["commit_ns"]) for t in samples]
            slow = max(samples,key=lambda t:t["ns"])
            row += [median(times)/1e6, max(times)/1e6, slow["rep"]+1, slow["ns"]/1e6,
                    (slow["ns"]-sum(slow["commit_ns"]))/1e6]
            row += [x/1e6 for x in slow["commit_ns"]]
        out.writerow(row+[r["scan"]["ns"]/1e6,r["verified"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split",action="store_true",help="separate the two independent builds")
    parser.add_argument("--split-values",action="store_true",help="read the split-index comparison")
    parser.add_argument("--series",action="store_true",help="use the continuous spread comparison")
    parser.add_argument("--reuse",action="store_true",help="use the three-way comparison")
    parser.add_argument("--commit",action="store_true",help="export timing breakdown and recycling for --reuse --series")
    parser.add_argument("--slow",action="store_true",help="extract >=50 ms transactions from both --reuse runs")
    args = parser.parse_args()
    if args.slow:
        if not args.reuse or args.series or args.commit or args.split or args.split_values:
            parser.error("--slow requires --reuse only")
        slow_transactions()
        sys.exit(0)
    if args.commit and not (args.reuse and args.series):
        parser.error("--commit requires --reuse --series")
    data = load(args.split_values or args.reuse,args.series,args.reuse)
    if args.commit:
        commit_report(data, args.split)
    else:
        export(data,args.split,args.series,args.reuse)
