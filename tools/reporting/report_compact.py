"""Cross-check complete trial matrices, transient reuse, OS probes and cache controls."""
import argparse
import csv
import json
from pathlib import Path

from research.storage.cold_points import ENGINES
from research.storage.compact_probe import REV
from benchmarks.workloads.compare_edits import BATCH, ROOT, SERIES, SIZES
from benchmarks.workloads.compare_tree_wal import check
from tools.reporting.report_managed import BURST, report, stats


def matrix(n):
    return ["pg","previous","compact"]+(["baseline-burst","burst","serial","pg-burst"] if n==max(SIZES) else [])


def points(root):
    for n in SIZES:
        for source in ("pg","nx","clone"):
            if source=="clone":
                if n!=max(SIZES):
                    continue
                data = json.loads((root/f"clone-{n}.json").read_text())
                engines,kinds = ENGINES,("clone","reread")
            else:
                data = json.loads((root/f"reads-{source}-{n}.json").read_text())
                engines = ["pg"] if source=="pg" else ["previous","compact","inline","uncached"]
                kinds = ("repeat","changing")
            check(len(data)==2*SERIES*len(engines)*len(kinds),source)
            for engine in engines:
                for kind in kinds:
                    g = [x for x in data if x["engine"]==engine and x.get("phase",x.get("kind"))==kind]
                    check([(x["run"],x["seq"]) for x in g]==
                          [(r,i+1) for r in (1,2) for i in range(SERIES)],"point order")
                    row = dict(rows=n,engine=engine,kind=kind,**stats(x["ns"] for x in g))
                    for r in (1,2):
                        part = [x for x in g if x["run"]==r]
                        z = stats(x["ns"] for x in part)
                        row[f"run{r}_median_ms"] = z["median_ms"]
                        row[f"run{r}_max_ms"] = z["max_ms"]
                        if "disk_read" in part[0]:
                            row[f"run{r}_disk_bytes"] = sum(x["disk_read"] for x in part)
                    if source!="pg":
                        check(all(x["rows"]==BATCH for x in g),"row count")
                        for k in ("preads","hits","misses","evictions","bypass","parallel","disk_read"):
                            if k in g[0]:
                                row[k] = sum(x[k] for x in g)
                        if "parallel" in row:
                            check(all(x["io_ok"] for x in g),"OS counters")
                            check(row["parallel"]==(len(g)*BATCH if engine in ("compact","uncached") else 0),row)
                    yield row


def overlap(a,an,b,bn):
    return max(0,min(a+an,b+bn)-max(a,b))


def io_row(d):
    w = d["watch"]
    s,jobs = d["samples"],d["cuts"]
    vm = w["vm"]
    check(vm[0]["start"]<s[-1]["start"] and vm[-1]["start"]>s[0]["start"],"clock mismatch")
    peak = max(s,key=lambda x:x["ns"])
    slow = max(s,key=lambda x:x["max_read_ns"])
    out = dict(engine=d["engine"],run=d["run"],max_ms=peak["ns"]/1e6,
               op=peak["op"],seq=peak["seq"],input_ms=peak["input_ns"]/1e6,
               max_event_read_ms=peak["read_ns"]/1e6,
               max_event_join_ms=peak["join_ns"]/1e6,max_event_sync_ms=peak["sync_ns"]/1e6,
               longest_read_ms=slow["max_read_ns"]/1e6,longest_read_tx=slow["tx"],
               max_sync_ms=max(x["sync_ns"] for x in s)/1e6,
               max_join_ms=max(x["join_ns"] for x in s)/1e6,
               worker_write_ms=max(x["write_ns"] for x in jobs)/1e6,
               worker_sync_ms=max(x["sync_ns"] for x in jobs)/1e6,
               over_50ms=sum(x["ns"]>=50000000 for x in s),
               over_1000ms=sum(x["ns"]>=1000000000 for x in s))
    for k in ("tree","base"):
        out[k+"_reads"] = len(w[k])
        out[k+"_max_ms"] = max(x["ns"] for x in w[k])/1e6
    hot = max(w["tree"],key=lambda x:x["ns"])
    around = [x["ns"] for x in w["base"] if overlap(x["start"],x["ns"],hot["start"],hot["ns"])]
    out.update(tree_write_overlap_ms=max(overlap(hot["start"],hot["ns"],
               j["start"],j["write_ns"]) for j in jobs)/1e6,
               tree_sync_overlap_ms=max(overlap(hot["start"],hot["ns"],
               j["start"]+j["write_ns"],j["sync_ns"]) for j in jobs)/1e6,
               concurrent_base_calls=len(around),concurrent_base_max_ms=max(around,default=0)/1e6)
    out["vm_gap_ms"] = max(b["start"]-a["start"] for a,b in zip(vm,vm[1:]))/1e6
    for k in ("pageins","pageouts","swapin","swapout","compress"):
        out[k] = vm[-1][k]-vm[0][k]
    if "read_at" in slow:
        check(all(x["io_ok"] for x in s),"missing disk counters")
        start,ns = slow["read_at"],slow["max_read_ns"]
        check(slow["start"]<=start and start+ns<=slow["start"]+slow["ns"],slow)
        write = max(jobs,key=lambda j:j["max_write_ns"])
        out.update(read_pos=slow["read_pos"],read_bytes=slow["read_bytes"],
                   read_tx_disk_bytes=slow["disk_read"],longest_write_ms=write["max_write_ns"]/1e6,
                   write_pos=write["write_pos"],write_bytes=write["write_bytes"],
                   disk_read_bytes=sum(x["disk_read"] for x in s),
                   disk_write_bytes=sum(x["disk_write"] for x in s),
                   read_sync_overlap_ms=max(overlap(start,ns,j["start"]+j["write_ns"],j["sync_ns"])
                                            for j in jobs)/1e6,
                   read_job_overlap_ms=max(overlap(start,ns,j["start"],j["end"]-j["start"])
                                           for j in jobs)/1e6,
                   read_write_overlap_ms=max(overlap(start,ns,j["write_at"],j["max_write_ns"])
                                             for j in jobs)/1e6)
        for k in ("tree","base"):
            out["read_"+k+"_overlap_ms"] = max(overlap(start,ns,x["start"],x["ns"])
                                                 for x in w[k])/1e6
    return out


def disk_windows(root,d):
    # On this host iostat -Id reports accumulated counts after its boot
    # line. Difference consecutive samples, reject a reset or format change.
    with (root/"disk.csv").open() as f:
        data = list(csv.DictReader(f))
    start = d["samples"][0]["start"]
    end = max(x["end"] for x in d["cuts"])
    windows = []
    for prev,r in zip(data,data[1:]):
        a,b = int(r["start"]),int(r["end"])
        if end<=a or start>=b:
            continue
        transfers = int(r["transfers"])-int(prev["transfers"])
        mb = round(float(r["mb"])-float(prev["mb"]),2)
        check(min(transfers,mb)>=0 and int(prev["end"])==a,"iostat counters")
        windows.append(dict(engine=d["engine"],run=d["run"],from_ms=(a-start)/1e6,
                            to_ms=(b-start)/1e6,transfers=transfers,mb=mb))
    check(windows and windows[0]["from_ms"]<=0 and windows[-1]["to_ms"]>=(end-start)/1e6,
          "iostat did not cover trial")
    return windows


def collect(root):
    tables = report(root,matrix)
    tables["points"] = list(points(root))
    with (root/"sync.csv").open() as source:
        trials = list(csv.DictReader(source))
    check(len(trials)==72 and {(int(x["turn"]),x["phase"]) for x in trials}==
          {(i,phase) for i in range(1,25) for phase in ("sync","idle","extend")},"sync probes")
    tables["sync"] = trials
    tables["io"] = []
    tables["spikes"] = []
    tables["workers"] = []
    if (root/"disk.csv").is_file():
        tables["disk"] = []
    for n in SIZES:
        for run in (1,2):
            final = {}
            for engine in matrix(n)[1:]:
                d = json.loads((root/f"{engine}-{n}-{run}.json").read_text())
                if engine=="pg-burst":
                    check(all(d["watch"][k] for k in ("base","tree","vm")),"missing probes")
                    w = d["watch"]
                    peak = max(d["samples"],key=lambda x:x["ns"])
                    record = dict(engine=engine,run=run,max_ms=peak["ns"]/1e6,
                                  op=peak["op"],seq=peak["seq"])
                    for k in ("base","tree"):
                        record[k+"_reads"] = len(w[k])
                        record[k+"_max_ms"] = max(x["ns"] for x in w[k])/1e6
                    for k in ("pageins","pageouts","swapin","swapout","compress"):
                        record[k] = w["vm"][-1][k]-w["vm"][0][k]
                    tables["io"].append(record)
                    continue
                old = engine in ("previous","baseline-burst")
                if old:
                    check(d["previous"]==REV,engine)
                else:
                    check(sum(x["folded"] for x in d["samples"])>0 and
                          d["settings"]["cache_bytes"]<=64*1024**2,"no reuse or cache limit")
                final.setdefault(old,d["final"])
                check(final[old]==d["final"],"layout changed between controls")
                if engine=="compact" and run==1:
                    r = d["repack"]
                    check(r["before"]==d["final"] and r["after"]==d["initial"]+8,r)
                if engine in BURST:
                    tables["io"].append(io_row(d))
                    if "disk" in tables:
                        tables["disk"].extend(disk_windows(root,d))
                if not old:
                    for x in d["samples"]:
                        if x["ns"]<50000000:
                            continue
                        start = x["start"]
                        j = max(d["cuts"],key=lambda j:overlap(start,x["ns"],j["start"],j["end"]-j["start"]))
                        sync = j["start"]+j["write_ns"]
                        tag = dict(rows=n,run=run,engine=engine,op=x["op"],seq=x["seq"],tx=x["tx"],
                                   ms=x["ns"]/1e6,read_ms=x["read_ns"]/1e6,
                                   longest_read_ms=x["max_read_ns"]/1e6,disk_read=x["disk_read"],
                                   input_ms=x["input_ns"]/1e6,wal_sync_ms=x["sync_ns"]/1e6,
                                   join_ms=x["join_ns"]/1e6,launch_ms=x["launch_ns"]/1e6)
                        if overlap(start,x["ns"],j["start"],j["end"]-j["start"]):
                            tag.update(worker_cut=j["cut"],worker_sync_ms=j["sync_ns"]/1e6,
                                       sync_overlap_ms=overlap(start,x["ns"],sync,j["sync_ns"])/1e6,
                                       pread_sync_overlap_ms=overlap(x["read_at"],x["max_read_ns"],
                                                                    sync,j["sync_ns"])/1e6)
                        tables["spikes"].append(tag)
                    for x in d["cuts"]:
                        tables["workers"].append(dict(rows=n,run=run,engine=engine,
                            tx=x["cut"],bytes=x["bytes"],chunks=x["chunks"],peak_bytes=x["write_bytes"],
                            peak_ms=x["max_write_ns"]/1e6,write_ms=x["write_ns"]/1e6,
                            sleep_ms=x["sleep_ns"]/1e6,sync_ms=x["sync_ns"]/1e6,
                            publish_ms=x["publish_ns"]/1e6,reset_ms=x["reset_ns"]/1e6))
    return {k:v for k,v in tables.items() if v}


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=ROOT/"out/compact")
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    a = p.parse_args()
    a.dest.mkdir(parents=True,exist_ok=True)
    for name,records in collect(a.root).items():
        fields = list(dict.fromkeys(k for r in records for k in r))
        with (a.dest/f"compact-wal-{name}.csv").open("w",newline="") as f:
            writer = csv.DictWriter(f,fields,lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)
        print(name,len(records))
