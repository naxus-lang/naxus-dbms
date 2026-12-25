"""Reconcile the ordered and baseline databases before exporting tail latencies."""
import argparse
import csv
import gzip
import io
import json
from pathlib import Path
from math import ceil

from benchmarks.workloads.compare_edits import OPS, SERIES
from benchmarks.workloads.platform_probe import SYSTEMS
from tools.reporting.report_managed import stats
from research.wal.sync_probe import OUT, ROOT, POLICY, SIZES, fingerprint, audit, check
from research.wal.sync_soak import CYCLES, validate_long


def write(dest, name, rows):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    def emit(stream):
        writer = csv.DictWriter(stream,fields,lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    if name=="events":
        with gzip.GzipFile(filename=str(dest/"sync-events.csv.gz"),mode="wb",mtime=0) as f:
            with io.TextIOWrapper(f,encoding="utf-8",newline="") as stream:
                emit(stream)
    else:
        with (dest/f"sync-{name}.csv").open("w",newline="") as f:
            emit(f)


def collect(dest,systems=SYSTEMS):
    dest.mkdir(parents=True,exist_ok=True)
    results,events,runs = [],[],[]
    cycles = {}
    for n in SIZES:
        digests = {i:fingerprint(n,i) for i in (1,2)}
        for system in systems:
            for kind in ("short","long","repeat"):
                if kind=="repeat" and (system!="Linux" or n!=max(SIZES)):
                    continue
                long = kind!="short"
                variants = ["base","ordered","pg"]
                if not long and system=="Linux":
                    variants.insert(1,"gate")
                if system=="Linux":
                    variants.insert(-1,"groups")
                    variants.insert(-1,"paced")
                if kind=="repeat":
                    variants = ["base","paced"]
                for v in variants:
                    ident = dict(system=system,rows=n,kind=kind,variant=v)
                    samples = []
                    for run in ((1,) if long else (1,2)):
                        part = "long" if long else str(run)
                        folder = OUT/"repeat" if kind=="repeat" else OUT
                        path = folder/f"{system}-{n}-{part}-{v}.json"
                        d = json.loads(path.read_text())
                        check((d["system"],d["rows"],d["run"],d["variant"])==(system,n,run,v),path)
                        if long:
                            validate_long(d)
                            hashes = [x["digest"] for x in d["samples"] if "digest" in x]
                            check(len(hashes)==CYCLES and hashes==cycles.setdefault(n,hashes),path)
                        else:
                            audit(d)
                            check(d["digest"]==digests[run],path)
                        entries = d["samples"]
                        samples.extend(dict(x,run=run) for x in entries)
                        record = dict(**ident,run=run,transactions=len(entries),wall_ms=d["wall_ns"]/1e6,
                                      requests_ms=sum(x["ns"] for x in entries)/1e6,
                                      checkpoint_ms=d["checkpoint"]["ns"]/1e6,final_bytes=d["final"])
                        if v!="pg":
                            jobs = d["cuts"]
                            count = d["checkpoint"]["collisions"]
                            check(d["settings"]["sync_policy"]==POLICY[v],path)
                            check(not POLICY[v] or count==0,path)
                            check(all(x["gate_ns"]+x["fsync_ns"]<=x["sync_ns"] for x in entries),path)
                            check(all(x["data_gate_ns"]+x["data_call_ns"]<=x["sync_ns"] and
                                      x["prepare_ns"]<=x["write_ns"] for x in jobs),path)
                            record.update(collisions=count,jobs=len(jobs),complete_ms=d["complete_ns"]/1e6,
                                          preparations=sum(x["prepare_ns"]>0 for x in jobs),
                                          prepare_ms=sum(x["prepare_ns"] for x in jobs)/1e6,
                                          data_fsync_max_ms=max(x["data_call_ns"] for x in jobs)/1e6,
                                          data_gate_max_ms=max(x["data_gate_ns"] for x in jobs)/1e6)
                        runs.append(record)
                    for op in OPS:
                        batch = sorted((x for x in samples if x["op"]==op),key=lambda x:x["ns"])
                        check(len(batch)==SERIES*(CYCLES if long else 2),ident)
                        row = dict(**ident,op=op,**stats(x["ns"] for x in batch))
                        if long:
                            row["p999_ms"] = batch[ceil(.999*len(batch))-1]["ns"]/1e6
                        row["over100ms"] = sum(x["ns"]>100_000_000 for x in batch)
                        results.append(row)
                        for rank,x in enumerate(batch,1):
                            item = dict(**ident,op=op,rank=rank,run=x["run"],seq=x["seq"],
                                        cycle=x.get("cycle",""),ms=x["ns"]/1e6)
                            if v!="pg":
                                for k in ("gate","fsync","sync","append","input","read","cpu","join","launch"):
                                    item[k+"_ms"] = x[k+"_ns"]/1e6
                            events.append(item)
    for key,rows in (("runs",runs),("times",results),("events",events)):
        write(dest,key,rows)
    write(dest,"tail",[x for x in events if x["rank"]>SERIES*(CYCLES if x["kind"]!="short" else 2)-25])
    print(len(runs),"runs",len(events),"transactions")


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    collect(p.parse_args().dest)
