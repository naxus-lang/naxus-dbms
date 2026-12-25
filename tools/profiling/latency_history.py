"""Repeat the entire sustained workload, including the lead-up to the last insert."""
import argparse
import json
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare_edits import COMPARISON, OPS, ROOT, SIZES, base, trial
from research.storage.latency_probe import build_probe, measure_one
from tools.reporting.report_edits import check
from tools.reporting.report_latency import distribution, parts, write


def order():
    for n in SIZES:
        for run in (1,2):
            for op in (OPS if run==1 else OPS[::-1]):
                for engine in (COMPARISON if run==1 else COMPARISON[::-1]):
                    yield n,run,op,engine


def measure(sdk, output):
    from tools.profiling.disk_counters import Disk
    disk = Disk()
    env = os.environ.copy()
    env.pop("NX_LATENCY_APPEND",None)
    try:
        with TemporaryDirectory(prefix="nxhistory-",dir="/private/tmp") as tmp:
            exe = build_probe(sdk,Path(tmp))

            def trace(d,op,batch,i):
                return measure_one(exe,d,batch,disk,env,i,op)

            with cluster() as db, output.open("w") as f:
                print(json.dumps({"pg":db.sql("select version()")}),file=f,flush=True)
                prior = None
                for n,run,op,engine in order():
                    if n!=prior:
                        base(db.root/"base",n)
                        prior = n
                    observer = trace if engine=="reuse" else None
                    r = trial(db,n,op,run,engine,split_values=True,series=True,observe=observer)
                    check(r,series=True)
                    print(json.dumps(r),file=f,flush=True)
    finally:
        disk.close()


def report(path):
    with path.open() as f:
        _, *records = map(json.loads,f)
    if [(r["n"],r["run"],r["op"],r["engine"]) for r in records]!=list(order()):
        raise ValueError("incorrect replay order or incomplete history")
    summary, slow = [], []
    for r in records:
        check(r,series=True)
        if r["engine"]!="pg":
            scan = r["scan"]
            if scan["rows"]!=r["verified"] or scan["reads"]!=scan["blocks"]+1+r["verified"]:
                raise ValueError("missing scan")
        if r["engine"]=="reuse":
            ts = r["samples"]
            peak = max(t["ns"] for t in ts)
            for s in ts:
                if s["ns"]>=50_000_000 or s["ns"]==peak:
                    slow.append(dict(n=r["n"],run=r["run"],op=r["op"],seq=s["seq"],
                                     total_ms=s["ns"]/1e6,median_ms=median(t["ns"] for t in ts)/1e6,
                                     **{"device_"+k:s["disk"][k] for k in s["disk"]},
                                     **{"median_device_"+k:median(t["disk"][k] for t in ts)
                                        for k in s["disk"]},
                                     pwrites=s["trace"]["pwrites"],reused_bytes=s["reused"],
                                     data_bytes=s["added"]+s["reused"]-s["slack"],
                                     head_bytes=s["head_bytes"],
                                     **{k+"_ms":v/1e6 for k,v in parts(s).items()}))
    for n in SIZES:
        for op in OPS:
            for engine in COMPARISON:
                rs = [r for r in records if (r["n"],r["op"],r["engine"])==(n,op,engine)]
                ts = [s for r in rs for s in r["samples"]]
                run,peak = max(((r["run"],s) for r in rs for s in r["samples"]),
                               key=lambda pair:pair[1]["ns"])
                clocks = [None]*7
                if engine!="pg":
                    phases = peak["commit_ns"]
                    clocks = [(peak["ns"]-sum(phases))/1e6]+[v/1e6 for v in phases]
                names = ("before_flush","flush","file_sync_close","head","dir_before","rename","dir_after")
                summary.append(dict(n=n,op=op,engine=engine,samples=len(ts),
                                    **distribution(s["ns"] for s in ts),
                                    above_50_ms=sum(s["ns"]>50e6 for s in ts),
                                    run1_max_ms=max(s["ns"] for s in rs[0]["samples"])/1e6,
                                    run2_max_ms=max(s["ns"] for s in rs[1]["samples"])/1e6,
                                    peak_run=run,peak_seq=peak["rep"]+1,
                                    **{"peak_"+key+"_ms":v for key,v in zip(names,clocks)},
                                    verified_per_run=rs[0]["verified"]))
    write("history",summary)
    write("history-slow",slow)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path,nargs="?")
    args = parser.parse_args()
    path = ROOT/"out"/"latency-history.jsonl"
    if args.sdk:
        measure(args.sdk,path)
    report(path)
