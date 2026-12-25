"""Reconcile the two tree runs, foreground stages and asynchronous cuts."""
import csv
import json
from math import ceil
from pathlib import Path
from statistics import median
import sys
from benchmarks.workloads.compare_edits import BATCH, OPS, SERIES, SIZES
from benchmarks.workloads.compare_tree_wal import check

PARTS = ("input_ns","read_ns","append_ns","sync_ns","join_ns","launch_ns")
CP = ("write_ns","sync_ns","publish_ns","reset_ns")


def stats(values):
    a = sorted(values)
    return dict(trials=len(a),median_ms=median(a)/1e6,p95_ms=a[ceil(.95*len(a))-1]/1e6,
                p99_ms=a[ceil(.99*len(a))-1]/1e6,max_ms=a[-1]/1e6)


def validate(d, burst):
    samples = d["samples"]
    check([(r["op"],r["seq"]) for r in samples]==
          [(op,k+1) for op in OPS for k in range(SERIES)], "incomplete")
    size = d["initial"]["bytes"]-32
    count = d["rows"]
    all_jobs = d["cuts"]+d.get("final_cuts",[])
    expected = []
    pending = log = remaining = 0
    for r in samples:
        w = r["wal"]
        count += {"insert":BATCH,"update":0,"delete":-BATCH}[r["op"]]
        size += w["growth"]
        check(w["size"]==size and w["rows"]==count,w)
        check(w["wal_bytes"]==69+BATCH*(18 if r["op"]=="delete" else 530), w)
        pending += w["growth"]
        remaining += 1
        log += w["wal_bytes"]
        if max(pending,log)>=32*1024**2:
            expected.append((size,pending))
            pending = log = remaining = 0
        check(w["pending"]==pending and sum(w[k] for k in PARTS)<=w["ns"],w)
        if not burst:
            check(r["direct"]["reads"]==w["reads"] and r["direct"]["added"]==w["growth"],r)
            check(r["check"]["rows"]==(0 if r["op"]=="delete" else BATCH),r)
            check(sorted(r["order"])==["direct","pg","wal"],r)
        # Count only writes which started inside a previously launched cut.
        w["overlap"] = int(any(k["start"] <= w["start"] < k["end"] for k in d["cuts"]))
        w["other_ns"] = w["ns"]-sum(w[k] for k in PARTS)
    if pending:
        expected.append((size,pending))
    check([(j["cut"],j["bytes"]) for j in all_jobs]==expected,expected)
    for j in all_jobs:
        check(j["end"]-j["start"]==sum(j[k] for k in CP),j)
    if not burst:
        check((d["wal_before_replay"],d["open"]["replayed"],d["final"])==
              (log,remaining,d["rows"]),d["open"])


def cost(d, burst):
    jobs = d["cuts"]+d.get("final_cuts",[])
    w = [r["wal"] for r in d["samples"]]
    row = dict(series="burst" if burst else "paired", rows=d["rows"],run=d["run"],
               initial_bytes=d["initial"]["bytes"],levels=d["initial"]["levels"],
               wal_bytes=sum(x["wal_bytes"] for x in w), growth=sum(x["growth"] for x in w),
               heads=32*len(jobs),cuts=len(jobs),overlap=sum(x["overlap"] for x in w),
               join_max_ms=max(x["join_ns"] for x in w)/1e6,
               worker_ms=sum(j["end"]-j["start"] for j in jobs)/1e6,
               longest_ms=max(j["end"]-j["start"] for j in jobs)/1e6,
               checkpoint_ms=d["checkpoint"]["ns"]/1e6,
               wall_ms=d["wall_ns"]/1e6 if burst else "",
               drained_ms=d["complete_ns"]/1e6 if burst else "",
               replayed=d.get("open",{}).get("replayed",""),
               reopen_ms="" if burst else d["open"]["ready"]/1e6,
               clean_ms="" if burst else d["clean"]["ready"]/1e6,
               pg_growth="" if burst else d["pg_after"]-d["pg_before"],
               pg_wal=d.get("pg_io",{}).get("wal_bytes",""),
               pg_relation="" if burst else sum(d[k]["relation_bytes"] for k in ("pg_io","pg_checkpoint_io")),
               pg_checkpoint_ms="" if burst else d["pg_checkpoint"]["ns"]/1e6)
    longest = max(jobs,key=lambda j:j["end"]-j["start"])
    for part in CP:
        row["longest_"+part.replace("_ns","_ms")] = longest[part]/1e6
    return row


def report(root):
    times, events, costs, overlaps, separate = [],[],[],[],[]
    for n in SIZES:
        for burst in (False, True):
            name = "tree-wal-burst" if burst else "tree-wal"
            runs = []
            for run in (1,2):
                d = json.loads((root/name/f"{n}-{run}.json").read_text())
                check((d["rows"],d["run"])==(n,run),name)
                validate(d,burst)
                costs.append(cost(d,burst))
                runs.extend((run,r) for r in d["samples"])
            if burst:
                for overlap in (0,1):
                    active = [r["wal"] for _,r in runs if r["wal"]["overlap"]==overlap]
                    if active:
                        overlaps.append(dict(rows=n,overlap=overlap,**stats([a["ns"] for a in active]),
                                             join_max_ms=max(a["join_ns"] for a in active)/1e6,
                                             sync_max_ms=max(a["sync_ns"] for a in active)/1e6))
            for op in OPS:
                for engine in (("wal",) if burst else ("wal","direct","pg")):
                    group = sorted(((i,r["seq"],r[engine]) for i,r in runs if r["op"]==op),
                                   key=lambda x:x[2]["ns"])
                    common = dict(rows=n,op=op,engine="burst" if burst else engine)
                    times.append(dict(**common,**stats([r["ns"] for _,_,r in group]),
                                      overlap=sum(r.get("overlap",0) for _,_,r in group) if engine=="wal" else ""))
                    for k in (1,2):
                        separate.append(dict(**common,run=k,
                                             **stats([r["ns"] for i,_,r in group if i==k])))
                    if engine!="wal":
                        continue
                    for rank,(run,seq,r) in zip(("p99","max"),group[-2:]):
                        event = dict(**common,rank=rank,run=run,seq=seq,ms=r["ns"]/1e6,
                                     overlap=r["overlap"],preads=r["preads"])
                        for k in (*PARTS,"other_ns","max_read_ns","cpu_ns"):
                            event[k.replace("_ns","_ms")] = r[k]/1e6
                        events.append(event)
    return {"times":times,"events":events,"costs":costs,"overlap":overlaps,"runs":separate}


if __name__=="__main__":
    source, dest = map(Path,sys.argv[1:])
    for name,rows in report(source).items():
        with (dest/f"tree-wal-{name}.csv").open("w",newline="") as f:
            writer = csv.DictWriter(f,rows[0].keys(),lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
