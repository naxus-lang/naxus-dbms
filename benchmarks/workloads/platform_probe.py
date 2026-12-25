"""Paired macOS / Ubuntu trials with the same workload and no external I/O probes."""
import argparse
import csv
from hashlib import sha256
import json
import platform
from pathlib import Path

from tools.build.build import ROOT
from benchmarks.workloads.compare_edits import OPS, SIZES, continuous, wire, payload
from benchmarks.workloads.compare_tree_wal import check
from benchmarks.workloads.managed_native import native_trial
from benchmarks.workloads.managed_probe import pg_trial, workload
from tools.reporting.report_managed import costs, stats, validate

OUT = ROOT/"out/platform"
SYSTEMS = ("Darwin","Linux")
ENGINES = ("elastic","pg-burst")


def fingerprint(n,run):
    h = sha256()
    for j,op in enumerate(OPS):
        for _,_,keys in continuous(n,op,run+100*j):
            h.update(wire(payload(op,keys)[1]))
    return h.hexdigest()


def audit(d):
    validate(d)
    if d["engine"]=="elastic":
        check(d["settings"]["reserve_target"]==0,"allocation")
        check(all(x["wal_calls"]>=1 and not x["header_ns"] and not x["payload_ns"]
                  for x in d["samples"]),"single buffer")
    else:
        check(d["pg"].startswith("PostgreSQL 19.0 "),d["pg"])


def measure(sizes,resume):
    system = platform.system()
    check(system in SYSTEMS,system)
    OUT.mkdir(parents=True,exist_ok=True)
    for n in sizes:
        for run in (1,2):
            digest = fingerprint(n,run)
            for engine in ENGINES[::1 if run==1 else -1]:
                name = OUT/f"{system}-{n}-{run}-{engine}.json"
                if resume and name.exists():
                    saved = json.loads(name.read_text())
                    audit(saved)
                    check(saved["digest"]==digest,name)
                    continue
                print("start",name.name,flush=True)
                if engine=="elastic":
                    d = native_trial(n,run,engine,workload,service="wal-elastic")
                else:
                    d = pg_trial(n,run,True,observe=False)
                d.update(engine=engine,system=system,run=run,rows=n,digest=digest,
                         kernel=platform.release(),machine=platform.machine())
                audit(d)
                tmp = name.with_suffix(".tmp")
                tmp.write_text(json.dumps(d)+"\n")
                tmp.replace(name)
                print("verified",name.name,flush=True)


def overlaps(sample,jobs):
    # Both timestamps use the engine monotonic clock. A coincident interval
    # alone does not establish that one operation blocked the other.
    start = sample["start"]
    end = start+sample["ns"]
    total = longest = 0
    for job in jobs:
        sync = job["start"]+job["write_ns"]
        duration = job["sync_ns"]
        shared = min(end,sync+duration)-max(start,sync)
        if shared>0:
            total += shared
            longest = max(longest,duration)
    return dict(data_sync_ms=longest/1e6,overlap_ms=total/1e6)


def report(dest):
    dest.mkdir(parents=True,exist_ok=True)
    times,runs,events = [],[],[]
    for n in SIZES:
        hashes = {run:fingerprint(n,run) for run in (1,2)}
        for system in SYSTEMS:
            for engine in ENGINES:
                records = []
                for run in (1,2):
                    path = OUT/f"{system}-{n}-{run}-{engine}.json"
                    d = json.loads(path.read_text())
                    audit(d)
                    check((system,n,run,engine,hashes[run])==
                          tuple(d[k] for k in ("system","rows","run","engine","digest")),path)
                    runs.append(dict(system=system,kernel=d["kernel"],machine=d["machine"],
                                     digest=d["digest"],pg=d.get("pg",""),**costs(d)))
                    for x in d["samples"]:
                        extra = overlaps(x,d["cuts"]) if engine=="elastic" else {}
                        records.append(dict(x,run=run,extra=extra))
                for op in OPS:
                    tag = dict(system=system,rows=n,op=op,engine=engine)
                    batch = sorted((x for x in records if x["op"]==op),key=lambda x:x["ns"])
                    check(len(batch)==100,tag)
                    times.append(dict(**tag,**stats(x["ns"] for x in batch)))
                    for rank,x in enumerate(batch,1):
                        e = dict(**tag,rank=rank,run=x["run"],seq=x["seq"],ms=x["ns"]/1e6)
                        for k in ("input","read","cpu","append","sync","launch","join"):
                            if k+"_ns" in x:
                                e[k+"_ms"] = x[k+"_ns"]/1e6
                        e.update(x["extra"])
                        events.append(e)
    for name,rows in (("times",times),("runs",runs),("events",events)):
        with (dest/f"platform-{name}.csv").open("w",newline="") as f:
            out = csv.DictWriter(f,list(dict.fromkeys(k for r in rows for k in r)),lineterminator="\n")
            out.writeheader()
            out.writerows(rows)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=("measure","report"))
    p.add_argument("--sizes",nargs="+",type=int,choices=SIZES,default=SIZES)
    p.add_argument("--resume",action="store_true")
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    args = p.parse_args()
    if args.action=="measure":
        measure(args.sizes,args.resume)
    else:
        report(args.dest)
