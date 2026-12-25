"""Decompose final output on the automatically reclaimed tree (without WAL)."""
import csv
import json
from pathlib import Path
from statistics import median
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from benchmarks.workloads.compare_edits import OPS, ROOT, SIZES, base, continuous, native, payload, wire
from benchmarks.workloads.compare_tree_wal import check, verify_stream
from research.storage.latency_probe import PHASES, build_probe

DETAIL = ("last_group","last_run","fflush","resize")


def measure(sdk, out):
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        exe = build_probe(sdk,root)
        src, result = root/"base",root/"result"
        n = SIZES[-1]
        base(src,n)
        native(root,"load-reuse",src,result)
        for run in (1,2):
            for op in (OPS if run==1 else OPS[::-1]):
                d = root/f"{run}-{op}"
                d.mkdir()
                for file in [root/"tree.nxb",*root.glob("nodes.*")]:
                    sp.run(["/bin/cp","-c",file,d/file.name],check=True)
                changes = {}
                for i,_,keys in continuous(n,op,run):
                    rows = payload(op,keys)[1]
                    changes.update(rows)
                    batch = d/"batch"
                    batch.write_bytes(wire(rows))
                    with batch.open("rb") as f:
                        data = sp.run([exe,op],cwd=d,stdin=f,capture_output=True,check=True)
                    trace,m = map(json.loads,data.stderr.splitlines())
                    check(sum(trace[k] for k in DETAIL)==trace["flush"],trace)
                    check(sum(trace[k] for k in PHASES)==m["ns"],trace)
                    row = dict(rows=n,op=op,run=run,seq=i+1,total_ms=m["ns"]/1e6)
                    for k in (*PHASES,*DETAIL,"cpu"):
                        row[k+"_ms"] = trace[k]/1e6
                    if not out.tell():
                        writer = csv.DictWriter(out,row.keys(),lineterminator="\n")
                        writer.writeheader()
                    writer.writerow(row)
                native(d,"scan",src,result)
                verify_stream(src,result,changes)
                out.flush()
                print("reuse verified",run,op,flush=True)


def report(source, dest):
    with source.open() as f:
        rows = list(csv.DictReader(f))
    with dest.open("w",newline="") as out:
        for op in OPS:
            group = sorted((r for r in rows if r["op"]==op),key=lambda r:float(r["total_ms"]))
            check(sorted((int(r["run"]),int(r["seq"])) for r in group)==
                  [(i,j) for i in (1,2) for j in range(1,51)],op)
            for rank,sample in [("median",None),("p99",group[98]),("max",group[-1]),
                                ("max_flush",max(group,key=lambda r:float(r["flush_ms"]))),
                                ("max_resize",max(group,key=lambda r:float(r["resize_ms"]))),
                                ("max_sync",max(group,key=lambda r:float(r["data_sync_ms"]))),
                                ("max_read",max(group,key=lambda r:float(r["node_read_ms"])))]:
                row = dict(op=op,rank=rank,run=sample["run"] if sample else "",
                           seq=sample["seq"] if sample else "")
                for k in group[0]:
                    if k.endswith("_ms"):
                        row[k] = sample[k] if sample else round(median(float(r[k]) for r in group),6)
                if not out.tell():
                    writer = csv.DictWriter(out,row.keys(),lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)


if __name__=="__main__":
    path = ROOT/"out/flush.csv"
    if sys.argv[1]=="--report":
        report(path,Path(sys.argv[2])/"tree-wal-flush.csv")
    else:
        with path.open("w",newline="") as out:
            measure(Path(sys.argv[1]),out)
