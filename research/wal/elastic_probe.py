"""Compare fixed and backpressure-aware cut boundaries with the same WAL guarantees."""
import argparse
import csv
import json
from pathlib import Path

from benchmarks.workloads.compare_edits import ROOT, SIZES
from benchmarks.workloads.compare_tree_wal import check
from tools.profiling.io_watch import Watch
from benchmarks.workloads.managed_native import native_trial
from benchmarks.workloads.managed_probe import workload
from tools.reporting.report_managed import validate, costs, stats, OPS
from tools.reporting.report_compact import io_row

N = max(SIZES)


def measure(root,run,engine):
    probe = Watch()
    cmd = "wal-elastic" if engine=="elastic" else "wal-compact"
    print(cmd,run,flush=True)
    d = native_trial(N,run,engine,workload,service=cmd,observe=probe)
    d.update(rows=N,engine=engine,run=run,watch=probe.trace)
    (root/f"{engine}-{N}-{run}.json").write_text(json.dumps(d)+"\n")
    validate(d)
    print("verified",engine,run,flush=True)


def report(root,dest):
    times,space,io,events = [],[],[],[]
    for engine in ("pg-burst","burst","elastic"):
        samples = []
        for run in (1,2):
            d = json.loads((root/f"{engine}-{N}-{run}.json").read_text())
            check((engine,N,run)==(d["engine"],d["rows"],d["run"]),"identity")
            validate(d)
            row = costs(d)
            if engine!="pg-burst":
                io.append(io_row(d))
                row.update(deferred=sum(x.get("deferred",0) for x in d["samples"]),
                           peak_generation=max(j["bytes"] for j in d["cuts"]),
                           longest_join_ms=max(x["join_ns"] for x in d["samples"])/1e6)
            space.append(row)
            samples.extend(dict(x,run=run) for x in d["samples"])
        for op in OPS:
            g = sorted((x for x in samples if x["op"]==op),key=lambda x:x["ns"])
            r = dict(engine=engine,op=op,**stats(x["ns"] for x in g))
            r["rows_per_s"] = round(1e14/sum(x["ns"] for x in g))
            for i in (1,2):
                r[f"run{i}_max_ms"] = max(x["ns"] for x in g if x["run"]==i)/1e6
            times.append(r)
            print(engine,op,*[round(r[k],3)for k in ("median_ms","p95_ms","p99_ms","max_ms")])
            for rank,x in enumerate(g[-2:],99):
                e = dict(engine=engine,op=op,rank=rank,run=x["run"],seq=x["seq"],ms=x["ns"]/1e6)
                for k in ("input","read","append","sync","join","launch"):
                    if k+"_ns" in x:
                        e[k+"_ms"] = x[k+"_ns"]/1e6
                events.append(e)
    dest.mkdir(parents=True,exist_ok=True)
    for name,records in dict(times=times,costs=space,io=io,events=events).items():
        with (dest/f"elastic-wal-{name}.csv").open("w",newline="") as f:
            w = csv.DictWriter(f,list(dict.fromkeys(k for r in records for k in r)),lineterminator="\n")
            w.writeheader()
            w.writerows(records)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=["measure","report"])
    p.add_argument("--root",type=Path,default=ROOT/"out/elastic")
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    p.add_argument("--runs",nargs="+",type=int,default=[1,2],choices=(1,2))
    args = p.parse_args()
    args.root.mkdir(parents=True,exist_ok=True)
    if args.action=="report":
        report(args.root,args.dest)
    else:
        for run in args.runs:
            for engine in (("elastic","burst") if run==1 else ("burst","elastic")):
                measure(args.root,run,engine)
