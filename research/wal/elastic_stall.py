"""Matched, update-only pressure test. Artificial delay is never used in the main comparison."""
import csv
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from tools.build.build import build, ROOT
from benchmarks.workloads.compare_edits import base, continuous, native, payload, wire
from benchmarks.workloads.compare_tree_wal import client, check, verify_stream
from tools.reporting.report_tree_wal import stats

N = 1000000


def trial(exe,d,run,service,ms,op="update",disable_update=False):
    mode,delta = {"insert":(6,1000),"update":(7,0),"delete":(8,-1000)}[op]
    src,batch,result = d/"base",d/"batch",d/"result"
    base(src,N)
    native(d,"load-reuse",src,result)
    env = {k:v for k,v in os.environ.items() if not k.startswith(("NX_BULK_","NX_INDEX_","NX_WAL_"))}
    env["NX_BULK_STALL_MS"] = str(ms)
    if disable_update:
        env["NX_BULK_DISABLE_UPDATE_DEFER"] = "1"
    samples,edits = [],{}
    with client(d,result,service,exe,env) as c:
        start = perf_counter_ns()
        for i,_,keys in continuous(N,op,100+run):
            changes = payload(op,keys)[1]
            edits.update(changes)
            batch.write_bytes(wire(changes))
            m = c.request(mode)
            check(m["seq"]==i+1 and m["rows"]==N+delta*(i+1),m)
            samples.append(m)
        checkpoint = c.request(9)
        elapsed = perf_counter_ns()-start
    with client(d,result,service,exe) as fresh:
        check(fresh.initial["seq"]==50 and fresh.initial["replayed"]==0,"restart")
        check(fresh.request(3)["rows"]==N+50*delta,"scan")
    verify_stream(src,result,edits)
    return samples,dict(run=run,deferred=sum(x["deferred"] for x in samples),
                        max_join_ms=max(x["join_ns"] for x in samples)/1e6,
                        peak_bytes=max(j["bytes"] for j in c.jobs),jobs=len(c.jobs),
                        checkpoint_ms=checkpoint["ns"]/1e6,drained_ms=elapsed/1e6)


def main():
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml",folder/"naxus.toml")
        shutil.copytree(ROOT/"src",folder/"src")
        build(ROOT/".work/sdk",project=folder,faults=True)
        exe = folder/"out/release/kv-bulk"
        groups = {}
        for ms in (0,100,1000):
            for run in (1,2):
                for service in ("wal-compact","wal-elastic")[::1 if run==1 else -1]:
                    with TemporaryDirectory() as work:
                        row,info = trial(exe,Path(work),run,service,ms)
                        groups.setdefault((ms,service),[]).append((row,info))
                        print(ms,service,info,flush=True)
        records = []
        for (ms,service),trials in groups.items():
            dist = stats(x["ns"] for xs,_ in trials for x in xs)
            for _,info in trials:
                records.append(dict(delay_ms=ms,engine=service,**info,**dist))
        dest = ROOT/"out/elastic"
        dest.mkdir(exist_ok=True,parents=True)
        with (dest/"elastic-wal-stall.csv").open("w",newline="") as f:
            w = csv.DictWriter(f,records[0].keys(),lineterminator="\n")
            w.writeheader()
            w.writerows(records)


if __name__=="__main__":
    main()
