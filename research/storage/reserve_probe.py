"""Compare the previous binary, combined deletes, and combined deletes with allocation."""
import argparse
import csv
import json
from pathlib import Path

from tools.build.build import ROOT
from benchmarks.workloads.compare_edits import OPS, SIZES
from benchmarks.workloads.compare_tree_wal import check
from tools.profiling.io_watch import Watch
from benchmarks.workloads.managed_native import baseline, native_trial
from benchmarks.workloads.managed_probe import workload
from tools.reporting.report_managed import costs, stats, validate

from research.storage import trial_output

OUT = trial_output(ROOT, "reserve")
REV = "0b93e040127312a6ab3021f58a158e7982e388f5"
VARIANTS = ("split","joined","reserved")


def audit(d):
    validate(d)
    v = d["variant"]
    if v=="pg-burst":
        return
    for x in d["samples"]:
        split = v=="split" and x["op"]=="delete"
        check(x["wal_calls"] >= 1+split,x)
        check(x["combined_ns"]==0 if split else x["header_ns"]==x["payload_ns"]==0,x)
    cfg = d["settings"]
    if v=="reserved":
        check(cfg["reserve_target"]==8*1024**2 and cfg["attempts"]==2,cfg)
    else:
        check(not cfg.get("reserve_target") and not any(x.get("reserve_bytes") for x in d["cuts"]),cfg)
    for j in d["cuts"]:
        check(j.get("reserve_ns",0)<=j["reset_ns"],j)


def measure(recheck=False):
    for run in (range(3,9) if recheck else (1,2)):
        for n in ((min(SIZES),) if recheck else SIZES):
            for label in VARIANTS[::1 if run%2 else -1]:
                print("start",label,n,run,flush=True)
                watch = Watch()
                d = native_trial(n,run,"elastic",workload,service="wal-elastic",
                                 binary=OUT/"split" if label=="split" else None,observe=watch,
                                 reserve_mib=8 if label=="reserved" else 0)
                d.update(engine="elastic",variant=label,rows=n,run=run,watch=watch.trace)
                audit(d)
                (OUT/f"{label}-{n}-{run}.json").write_text(json.dumps(d)+"\n")
                print("verified",label,n,run,d["settings"].get("reserved"),flush=True)


def save(dest,name,data):
    with (dest/f"reserve-{name}.csv").open("w",newline="") as f:
        writer = csv.DictWriter(f,list(dict.fromkeys(k for row in data for k in row)) or ["variant","op","run","seq","ms"],lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)


def observations(d,x):
    if "start" not in x or not d.get("watch") or "cuts" not in d:
        return {}
    start = x["start"]
    end = start+x["ns"]
    out = {}
    for name in ("base","tree"):
        overlap = [y["ns"] for y in d["watch"][name]
                   if y["start"]<end and y["start"]+y["ns"]>start]
        out[name+"_reads"] = len(overlap)
        if overlap:
            out[name+"_max_ms"] = max(overlap)/1e6
    out["workers"] = sum(j["start"]<end and j["end"]>start for j in d["cuts"])
    out["tx"] = x["tx"]
    prev = max((j["cut"] for j in d["cuts"] if j["cut"]<x["tx"]),default=0)
    out["log_end_bytes"] = sum(y["wal_bytes"] for y in d["samples"][prev:x["tx"]])
    for j in d["cuts"]:
        sync = j["start"]+j["write_ns"]
        overlap = min(end,sync+j["sync_ns"])-max(start,sync)
        if overlap>0:
            out["data_sync_ms"] = max(out.get("data_sync_ms",0),j["sync_ns"]/1e6)
            out["overlap_ms"] = out.get("overlap_ms",0)+overlap/1e6
    return out


def recheck_report(dest):
    dest.mkdir(exist_ok=True,parents=True)
    results,slow = [],[]
    n = min(SIZES)
    for variant in VARIANTS:
        samples = []
        for run in range(3,9):
            d = json.loads((OUT/f"{variant}-{n}-{run}.json").read_text())
            check((d["variant"],d["rows"],d["run"])==(variant,n,run),variant)
            audit(d)
            samples.extend(dict(x,run=run) for x in d["samples"])
            for x in d["samples"]:
                if x["ns"]>=10_000_000:
                    slow.append(dict(variant=variant,op=x["op"],run=run,seq=x["seq"],
                                     ms=x["ns"]/1e6,input_ms=x["input_ns"]/1e6,
                                     append_ms=x["append_ns"]/1e6,sync_ms=x["sync_ns"]/1e6,
                                     **observations(d,x)))
        for op in OPS:
            for run in [*range(3,9),"all"]:
                batch = [x for x in samples if x["op"]==op and run in (x["run"],"all")]
                row = dict(variant=variant,op=op,run=run,**stats(x["ns"] for x in batch))
                for k in ("append","sync","input"):
                    row.update({k+"_"+key:value for key,value in
                                stats(x[k+"_ns"] for x in batch).items() if key!="trials"})
                results.append(row)
    save(dest,"recheck",results)
    save(dest,"slow",slow)


def report(dest):
    dest.mkdir(exist_ok=True,parents=True)
    times,events,runs = [],[],[]
    for n in SIZES:
        for v in ("pg-burst",*VARIANTS):
            rows = []
            for run in (1,2):
                d = json.loads((OUT/f"{v}-{n}-{run}.json").read_text())
                d.setdefault("variant",d["engine"])
                check((d["rows"],d["run"],d["variant"])==(n,run,v),v)
                audit(d)
                r = dict(variant=v,wall_ms=d["wall_ns"]/1e6,**costs(d))
                if v!="pg-burst":
                    cfg = d["settings"]
                    jobs = d["cuts"]
                    r.update(complete_ms=d["complete_ns"]/1e6,ready_ms=cfg["ready"]/1e6,
                             initial_reserved=cfg.get("reserved",0),initial_errors=cfg.get("errors",0),
                             reset_reserved=sum(x.get("reserve_bytes",0) for x in jobs),
                             reset_errors=sum(bool(x.get("reserve_errno",0)) for x in jobs),
                             reserve_ms=sum(x.get("reserve_ns",0) for x in jobs)/1e6)
                runs.append(r)
                rows.extend(dict(x,run=run,observed=observations(d,x)) for x in d["samples"])
            for op in OPS:
                key = dict(rows=n,variant=v,op=op)
                g = sorted((x for x in rows if x["op"]==op),key=lambda x:x["ns"])
                check(len(g)==100,key)
                t = dict(**key,**stats(x["ns"] for x in g))
                if v!="pg-burst":
                    t["calls"] = sum(x["wal_calls"] for x in g)
                    for k in ("append","sync","input","read"):
                        dist = stats(x[k+"_ns"] for x in g)
                        for field in ("median_ms","p99_ms","max_ms"):
                            t[k+"_"+field] = dist[field]
                times.append(t)
                for rank,x in enumerate(g,1):
                    e = dict(**key,rank=rank,run=x["run"],seq=x["seq"],ms=x["ns"]/1e6)
                    for k in ("input","copy","read","cpu","append","header","payload","combined","sync","launch","join"):
                        if k+"_ns" in x:
                            e[k+"_ms"] = x[k+"_ns"]/1e6
                    if "wal_calls" in x:
                        e["calls"] = x["wal_calls"]
                    e.update(x["observed"])
                    events.append(e)
                print(n,v,op,*[round(t[k+"_ms"],3) for k in ("median","p95","p99","max")])
    for k,rows in (("times",times),("events",events),("runs",runs)):
        save(dest,k,rows)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=("baseline","measure","report","recheck","recheck-report"))
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    args = p.parse_args()
    OUT.mkdir(exist_ok=True,parents=True)
    if args.action=="baseline":
        baseline(ROOT/".work/sdk",REV,OUT/"split")
    elif args.action in ("measure","recheck"):
        measure(args.action=="recheck")
    elif args.action=="recheck-report":
        recheck_report(args.dest)
    else:
        report(args.dest)
