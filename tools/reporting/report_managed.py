"""Reconcile operations, worker generations and space before emitting CSVs."""
import csv
import json
from pathlib import Path
import sys

from benchmarks.workloads.compare_edits import BATCH, OPS, SERIES, SIZES
from benchmarks.workloads.compare_tree_wal import check
from benchmarks.workloads.managed_native import PRIOR
from tools.reporting.report_tree_wal import CP, PARTS, stats


BURST = {"elastic","baseline-burst","burst","serial","pg-burst"}


def validate(d):
    engine = d["engine"]
    rows = d["samples"]
    check([(x["op"],x["seq"]) for x in rows]==
          [(op,i+1) for op in OPS for i in range(SERIES)],"incomplete trial")
    pg,old = engine in ("pg","pg-burst"),engine=="prior"
    if engine not in BURST:
        for x in rows:
            n = 0 if x["op"]=="delete" else BATCH
            check((x["check"] if pg else x["check"]["rows"])==n,"point verification")
    if pg:
        check(d["pg"].endswith("|on|fsync|on|on|on") and d["io"]["checkpoints"]>=1,d["pg"])
        return
    if old:
        check(d["prior"]==PRIOR,"baseline commit")
    else:
        cfg = d["settings"]
        cache = 0 if engine=="uncached" else 64*1024**2
        rate = 0 if engine in ("whole","unpaced") else 2048*1024**2
        chunk = 128*1024**2 if engine=="whole" else 512*1024
        check(cfg["rate"]==rate and cfg["chunk_bytes"]==chunk and
              0<=cfg["cache_bytes"]<=cache and bool(cfg["cache_bytes"])==bool(cache),cfg)
    count = d["rows"]
    size = d["initial"]-d["load"]["head_bytes"]
    order = []
    free = log = pending = folded = 0
    for i,x in enumerate(rows,1):
        count += {"insert":BATCH,"update":0,"delete":-BATCH}[x["op"]]
        size += x["growth"]
        check(x["size"]==size and x["rows"]==count,x)
        check(x["wal_bytes"]==69+BATCH*(18 if x["op"]=="delete" else 530),x)
        check(sum(x[k] for k in PARTS)<=x["ns"],x)
        if not old:
            free += x["retired"]+x["slack"]-x["reused"]-x.get("folded",0)
            check(x["free"]==free and x["tx"]==i,x)
            check(x["staged"]==x["growth"]+x["reused"],x)
        pending += x.get("staged",x["growth"])
        log += x["wal_bytes"]
        folded += x.get("folded",0)
        due = max(pending+folded,log)>=32*1024**2
        if x.get("deferred"):
            check(engine=="elastic" and order and due and log<32*1024**2
                  and pending<96*1024**2 and pending+folded<192*1024**2,x)
        elif due:
            order.append((size if old else i,pending))
            log = pending = folded = 0
        check(x["pending"]==pending,x)
    if pending:
        order.append((size if old else len(rows),pending))
    check([(j["cut"],j["bytes"]) for j in d["cuts"]]==order,order)
    for j in d["cuts"]:
        check(j["end"]-j["start"]==sum(j[k] for k in CP),j)
        if not old:
            check(0<j["largest"]<=chunk and j["chunks"]*chunk>=j["bytes"]+j["head_bytes"],j)
            check(rate or not j["sleep_ns"],j)
    check(d["final"]==size+d["head"] and d["scan"]["rows"]==count and
          d["clean"]["replayed"]==d["checkpoint"]["pending"]==0,"restart")
    if not old:
        check(d["checkpoint"]["free"]==free and d["clean"]["seq"]==len(rows)
              and d["cuts"][-1]["head_bytes"]==d["head"],"published root")


def costs(d):
    rows = d["samples"]
    out = dict(engine=d["engine"],rows=d["rows"],run=d["run"],initial_bytes=d["initial"],
               final_bytes=d["final"],increase_bytes=d["final"]-d["initial"],
               requests_ms=sum(x["ns"] for x in rows)/1e6,checkpoint_ms=d["checkpoint"]["ns"]/1e6)
    if d["engine"] in ("pg","pg-burst"):
        return dict(out,wal_bytes=d["io"]["wal_bytes"],pg_relation_bytes=d["io"]["relation_bytes"])
    old = d["engine"]=="prior"
    jobs = d["cuts"]
    out.update(wal_bytes=sum(x["wal_bytes"] for x in rows),levels=d["load"]["levels"],
               staged_bytes=sum(j["bytes"] for j in jobs),head_bytes=d["head"],
               heads_written_bytes=sum(j.get("head_bytes",32) for j in jobs),
               jobs=len(jobs),worker_ms=sum(j["end"]-j["start"] for j in jobs)/1e6,
               longest_ms=max(j["end"]-j["start"] for j in jobs)/1e6,
               restart_ms=d["clean"]["ready"]/1e6,scan_ms=d["scan"]["ns"]/1e6)
    for key in CP:
        out["worker_"+key[:-2]+"ms"] = sum(j[key] for j in jobs)/1e6
    if not old:
        out.update(free_bytes=d["checkpoint"]["free"],chunks=sum(j["chunks"] for j in jobs),
                   largest_bytes=max(j["largest"] for j in jobs),
                   sleep_ms=sum(j["sleep_ns"] for j in jobs)/1e6)
        for key in ("rate","cache_bytes","chunk_bytes"):
            out[key] = d["settings"][key]
        for key in ("retired","slack","reused"):
            out[key+"_bytes"] = sum(x[key] for x in rows)
    if "folded" in rows[0]:
        out["folded_bytes"] = sum(x["folded"] for x in rows)
    if d.get("repack"):
        r = d["repack"]
        out.update(packed_bytes=r["after"],pack_ms=r["total_ns"]/1e6,
                   pack_build_ms=r["build_ns"]/1e6)
    return out


def report(root,matrix=None):
    times,events,space,reads,runs = [],[],[],[],[]
    for n in SIZES:
        engines = ["pg","prior","managed"]
        if n==max(SIZES):
            engines.extend(["uncached","unpaced","whole","burst"])
        for engine in (matrix(n) if matrix else engines):
            samples,jobs = [],{}
            for run in (1,2):
                d = json.loads((root/f"{engine}-{n}-{run}.json").read_text())
                check((d["rows"],d["run"],d["engine"])==(n,run,engine),"wrong file")
                validate(d)
                space.append(costs(d))
                samples.extend(dict(x,run=run) for x in d["samples"])
                jobs[run] = d.get("cuts",[])
            for op in OPS:
                group = sorted((x for x in samples if x["op"]==op),key=lambda x:x["ns"])
                tag = dict(rows=n,engine=engine,op=op)
                ns = [x["ns"] for x in group]
                times.append(dict(tag,**stats(ns),rows_per_s=round(BATCH*len(ns)*1e9/sum(ns))))
                for run in (1,2):
                    vals = [x["ns"] for x in group if x["run"]==run]
                    runs.append(dict(tag,run=run,**stats(vals)))
                if engine in ("pg","pg-burst"):
                    continue
                for rank,x in enumerate(group[-2:],99):
                    event = dict(tag,rank=rank,run=x["run"],seq=x["seq"],ms=x["ns"]/1e6,
                                 cpu_ms=x["cpu_ns"]/1e6,preads=x["preads"],
                                 longest_read_ms=x["max_read_ns"]/1e6)
                    for part in PARTS:
                        event[part[:-2]+"ms"] = x[part]/1e6
                    event["other_ms"] = (x["ns"]-sum(x[k] for k in PARTS))/1e6
                    # Durations of the job with the longest overlap, not
                    # extra foreground stages to add to the request time.
                    def overlap(j):
                        return min(x["start"]+x["ns"],j["end"])-max(x["start"],j["start"])
                    job = max(jobs[x["run"]],key=overlap)
                    if overlap(job)>0:
                        event.update(overlap_ms=overlap(job)/1e6,worker_cut=job["cut"],
                                     job_write_ms=job["write_ns"]/1e6,
                                     job_sync_ms=job["sync_ns"]/1e6,
                                     job_sleep_ms=job.get("sleep_ns",0)/1e6)
                    events.append(event)
                for kind in ("edit","check"):
                    if kind=="check" and engine in BURST:
                        continue
                    series = group if kind=="edit" else [x["check"] for x in group]
                    record = dict(tag,kind=kind,**stats(x["ns"] for x in series))
                    for key in ("reads","preads","hits","misses","evictions","bypass"):
                        if key in series[0]:
                            record[key] = sum(x[key] for x in series)
                    reads.append(record)
    return dict(times=times,events=events,costs=space,reads=reads,runs=runs)


if __name__=="__main__":
    root,dest = map(Path,sys.argv[1:])
    for name,records in report(root).items():
        fields = list(dict.fromkeys(k for r in records for k in r))
        with (dest/f"managed-wal-{name}.csv").open("w",newline="") as f:
            w = csv.DictWriter(f,fields,lineterminator="\n")
            w.writeheader()
            w.writerows(records)
        print(name,len(records))
