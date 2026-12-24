"""Validate paired trials. Recreate the latency and checkpoint CSVs for docs."""
from collections import defaultdict
import csv
import json
from math import ceil
from pathlib import Path
from statistics import median
import sys
import struct

from check import eq
from wal_probe import ENGINES, LAYOUTS, PRIOR, OPS, SIZES, TASKS, SEEDS, rotate, workload, answer, seed


def percentiles(samples, div):
    a = sorted(map(int,samples))
    return [x/div for x in (median(a), a[ceil(len(a)*.95)-1], a[ceil(len(a)*.99)-1], a[-1])]


def validate_pages(meta, n):
    """Reconstruct every cut from input keys and compare complete page contents."""
    if meta["prior"] is not None:
        eq(meta["prior"],PRIOR)
        eq(sorted(meta["native"]+["pg"]),sorted(ENGINES))
    else:
        eq(sorted(meta["native"]),sorted(LAYOUTS))
    changed = set()
    packed = {}
    public = {i:i%97 for i in range(1000,n+1,1000)}
    previous = {}
    previous_index = {}
    cuts = []
    pages = indexes = auto_bytes = 0

    def expected_checkpoint(seq):
        nonlocal pages,indexes,previous_index,auto_bytes
        data = {k:bytes(packed[k]) for k in changed}
        pages += sum(previous.get(k)!=v for k,v in data.items())
        previous.update(data)
        content = b"".join(struct.pack("<II",k,public[k]) for k in sorted(public))
        index = {i:content[i:i+4096].ljust(4096,b"\0") for i in range(0,len(content),4096)}
        indexes += sum(previous_index.get(k)!=v for k,v in index.items())
        previous_index = index
        auto_bytes += 44 + 8*(ceil(n/1024)+len(index))
        cuts.append((seq,pages,indexes,auto_bytes+4096*(pages+indexes)))
        changed.clear()

    for seq,(_,_,batch,_,_) in enumerate(workload(n,120)):
        group = {(i-1)//1024 for i,_,_ in batch}
        if len(changed | group)>3072:
            expected_checkpoint(seq)
        changed.update(group)
        for i,p,v in batch:
            k,j = divmod(i-1,1024)
            if k not in packed:
                packed[k] = bytearray(4096)
            struct.pack_into("<I",packed[k],4*j,(p<<8)+v+1)
            if p==1:
                public[i] = v
            else:
                public.pop(i,None)
    remaining = len(changed)
    expected_checkpoint(366)
    for name in LAYOUTS:
        a = meta["edits"][name]
        eq(a["dirty"],remaining)
        eq(len(a["history"]),len(cuts)-1)
        eq(a["checkpoints"],len(cuts)-1)
        for record,(at,data,idx,_) in zip(a["history"],cuts[:-1],strict=True):
            eq((record["cut"],record["data_pages"],record["index_pages"]),(at,data,idx))
        prev = cuts[-2] if len(cuts)>1 else (0,0,0,0)
        eq(a["wal_bytes"],(366-prev[0])*416)
        eq(a["image_bytes"],prev[3])
        info = meta["flush"][name]
        eq((info["details"]["data_pages"],info["details"]["index_pages"]),
           (cuts[-1][1]-prev[1],cuts[-1][2]-prev[2]))
        eq(info["image_bytes"],cuts[-1][3]-prev[3])


def results(folder, n):
    meta = json.loads((folder/f"{n}.json").read_text())
    eq((meta["n"],meta["rounds"]), (n,120))
    with (folder/f"{n}.csv").open() as f:
        rows = list(csv.DictReader(f))
    pools = defaultdict(dict)
    for row in rows:
        key = (row["phase"], row["op"], row["engine"])
        trial = int(row["trial"])
        if trial in pools[key] or (row["ns"] and int(row["ns"]) < 0):
            raise ValueError(row)
        pools[key][trial] = row
    current = {}
    touched, dirty, forced = set(), set(), set()
    peak = 0
    for trial,op,changes,state,public in workload(n,120):
        current[trial*3+OPS.index(op)] = answer(n,state,public,"public",0)
        pages = {(i-1)//1024 for i,_,_ in changes}
        if len(dirty | pages) > 4096:
            forced.add((trial,op))
            dirty.clear()
        touched.update(pages)
        dirty.update(pages)
        peak = max(peak,len(dirty))
    paired = "native" in meta
    if paired:
        validate_pages(meta,n)
    for e in LAYOUTS:
        if paired and not meta["prior"]:
            continue
        name = "prior_"+e if paired else e
        stats = meta["edits"][name]
        eq((stats["dirty"],stats["peak"],stats["checkpoints"]),(len(dirty),peak,len(forced)))
        eq(meta["flush"][name]["image_bytes"],44+4100*len(touched)+8*len(public))
    eq(meta["checked"],dict(touched=len(state), deleted=sum(v[0]==2 for v in state.values()),
                            public=len(public), total=current[359]))
    base = set(range(1000,n+1,1000))
    expected = {}
    for task in TASKS:
        for k in range(SEEDS):
            for before in (False, True):
                expected[task,k,before] = answer(n, {} if before else state,
                                                 base if before else public,task,seed(n,k))
    phases = ["edit","initial","mixed","updated","overlap","flushed","restart"]
    if "vacuum_ns" in meta:
        phases.append("vacuum")
    for phase in phases:
        ops = OPS if phase=="edit" else ["public"] if phase in ("mixed","overlap") else TASKS
        for op in ops:
            engines = (*meta.get("native",LAYOUTS),"pg")
            if not paired and (phase=="initial" or (op=="public" and phase in ("updated","flushed","restart","vacuum"))):
                engines += ("base_row","base_column")
            for name in engines:
                pool = pools.pop((phase,op,name))
                if phase!="overlap":
                    trials = range(-6,360) if phase=="mixed" else range(-2 if phase=="edit" else -SEEDS,120)
                    eq(sorted(pool),list(trials))
                for t,r in pool.items():
                    if phase != "overlap":
                        offset = OPS.index(op)*2 if phase=="edit" else 0
                        eq(rotate(engines,t+offset)[int(r["position"])], name)
                    if phase == "edit":
                        want = 32
                        if paired and name in LAYOUTS:
                            eq(int(r["auto_flush_ns"])<=int(r["ns"]),True)
                            at = int(r["start_ns"])
                            overlaps = any(h["begin"] < at+int(r["ns"]) and h["end"] > at
                                           for h in meta["edits"][name]["history"])
                            eq(int(r["overlapping"]),int(overlaps))
                        else:
                            eq(int(r["auto_flush_ns"])>0, name!="pg" and (t,op) in forced)
                    elif phase == "mixed":
                        want = current[t]
                    else:
                        want = expected[op,t%SEEDS,phase=="initial"]
                    eq(int(r["result"]),want)
                measured = [r for t,r in pool.items() if t>=0]
                for field,label in (("ns","internal"), ("client_ns","client")):
                    if phase=="edit" and label=="client":
                        continue
                    if phase=="overlap" and name=="pg" and label=="internal":
                        continue
                    times = [r[field] for r in measured]
                    div = 1e6 if phase=="edit" else 1000
                    med,p95,p99,worst = percentiles(times,div)
                    result = dict(rows=n, phase=phase, op=op, engine=name, clock=label,
                               trials=len(times), unit="ms" if phase=="edit" else "us",
                               median=med,p95=p95,p99=p99,maximum=worst,
                               stalls=sum(int(x["auto_flush_ns"])>0 for x in measured))
                    if paired:
                        result["overlapping"] = sum(int(x["overlapping"]) for x in measured)
                    yield result
    eq(len(pools),0)


def costs(folder,n):
    meta = json.loads((folder/f"{n}.json").read_text())
    paired = "native" in meta
    for name in ENGINES if meta.get("prior") else (*LAYOUTS,"pg"):
        row = dict(rows=n,engine=name,transactions=366,**meta["checked"],
                   wal_bytes=meta["pg_wal_bytes"],peak_dirty_pages="",forced_count="",
                   forced_bytes="",forced_ms="",reopen_ms="",replayed="",worker_ms="",
                   checkpoint_ms=meta["pg_checkpoint_ns"]/1e6,checkpoint_bytes="",clean_open_ms="")
        row["heap_before"] = row["heap_after"] = row["heap_vacuum"] = row["vacuum_ms"] = ""
        if name == "pg":
            for key,plan in (("heap_before","initial_plan"),("heap_after","after_plan"),
                             ("heap_vacuum","vacuum_plan")):
                if plan in meta:
                    node = meta[plan][0]["Plan"]["Plans"][0]
                    row[key] = node.get("Heap Fetches",node["Node Type"])
            if "vacuum_ns" in meta:
                row["vacuum_ms"] = meta["vacuum_ns"]/1e6
        if paired:
            row.update(data_pages="",index_pages="",tail_bytes="",pressure="",join_ms="",
                       max_join_ms="",checkpoint_total_bytes="",worker_total_ms="")
        if name != "pg":
            a,b,c,d = (meta[k][name] for k in ("edits","reopen","flush","clean"))
            eq((a["seq"],b["seq"],d["seq"],d["wal_bytes"]),(366,366,366,0))
            eq(a["wal_bytes"],b["replayed"]*416)
            eq(c["stats"]["dirty"],0)
            if a["peak"] > 4096:
                raise ValueError(a)
            row.update(wal_bytes=a["seq"]*416,peak_dirty_pages=a["peak"],
                       forced_count=a["checkpoints"],forced_bytes=a["image_bytes"],
                       forced_ms=a["flush_ns"]/1e6,reopen_ms=b["open_ns"]/1e6 if "open_ns" in b else "",
                       replayed=b["replayed"],worker_ms=c["worker_ns"]/1e6,
                       checkpoint_ms=c["stats"]["flush_ns"]/1e6,
                       checkpoint_bytes=c["image_bytes"], clean_open_ms=d["open_ns"]/1e6 if "open_ns" in d else "")
            if paired:
                row["checkpoint_total_bytes"] = a["image_bytes"]+c["image_bytes"]
                if name in LAYOUTS:
                    extra = a["details"]
                    row.update(data_pages=extra["data_pages"]+c["details"]["data_pages"],
                               index_pages=extra["index_pages"]+c["details"]["index_pages"],
                               tail_bytes=extra["tail_bytes"],pressure=extra["pressure"],
                               join_ms=extra["wait_ns"]/1e6, max_join_ms=extra["max_wait_ns"]/1e6,
                               worker_total_ms=sum(h["end"]-h["begin"] for h in a["history"])/1e6)
        yield row


def events(folder,n):
    """Retain tail transactions and checkpoint intersections for inspection."""
    with (folder/f"{n}.csv").open() as f:
        samples = [r for r in csv.DictReader(f) if r["phase"]=="edit" and int(r["trial"])>=0]
    meta = json.loads((folder/f"{n}.json").read_text())
    for op in OPS:
        for name in ENGINES if meta.get("prior") else (*LAYOUTS,"pg"):
            group = sorted((r for r in samples if r["op"]==op and r["engine"]==name),
                           key=lambda r:int(r["ns"]))
            eq(len(group),120)
            for rank,x in enumerate(group,1):
                if rank >= 119 or int(x["overlapping"]) or int(x["auto_flush_ns"]):
                    yield dict(rows=n,op=op,engine=name,round=int(x["trial"])+1,rank=rank,
                               elapsed_ms=int(x["ns"])/1e6,completion_ms=int(x["auto_flush_ns"])/1e6,
                               overlapping=x["overlapping"])


if __name__ == "__main__":
    method, source = sys.argv[1:]
    emit = {"times":results,"costs":costs,"events":events}[method]
    rows = [row for n in SIZES for row in emit(Path(source),n)]
    writer = csv.DictWriter(sys.stdout,rows[0].keys(),lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
