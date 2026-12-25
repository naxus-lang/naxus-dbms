"""Unpaced index writes. No other engines or validation between commits."""
import argparse
import json
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from benchmarks.workloads.compare import VALUE
from benchmarks.workloads.compare_edits import BATCH, OPS, ROOT, SIZES, base, continuous, native, payload, wire
from benchmarks.workloads.compare_tree_wal import check, client, verify_stream


def read_index(directory, n):
    # In the freshly built split fixture, all fixed payloads (including
    # their 4-byte checksums) precede the first leaf. No tree edits yet.
    t = perf_counter_ns()
    nodes, = directory.glob("nodes.*")
    total = 0
    with nodes.open("rb") as f:
        f.seek(n*(len(VALUE)+4))
        while block := f.read(1024*1024):
            total += len(block)
    return dict(index_bytes=total, prefetch_ns=perf_counter_ns()-t)


def measure(size, out, warm):
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        src, result = root/"base",root/"result"
        base(src,size)
        initial = native(root,"load-split",src,result)
        for run in (1,2):
            d = root/str(run)
            d.mkdir()
            for file in [root/"tree.nxb",*root.glob("nodes.*")]:
                sp.run(["/bin/cp","-c",file,d/file.name],check=True)
            records = []
            changes = {}
            count = size
            # Prepare everything before the clock. Renames and pipe I/O
            # between requests enter wall_ns but not each internal time.
            for j,op in enumerate(OPS):
                for i,_,keys in continuous(size,op,run+j*100):
                    changed = payload(op,keys)[1]
                    changes.update(changed)
                    (d/f"{op}-{i}").write_bytes(wire(changed))
                    count += {"insert":BATCH,"update":0,"delete":-BATCH}[op]
                    records.append(dict(op=op,seq=i+1,rows=count))
            with client(d,result) as c:
                prefetch = read_index(d,size) if warm else {}
                t = perf_counter_ns()
                for entry in records:
                    (d/f"{entry['op']}-{entry['seq']-1}").replace(d/"batch")
                    entry["wal"] = c.request(6+OPS.index(entry["op"]))
                    check(entry["wal"]["rows"]==entry["rows"], entry)
                elapsed = perf_counter_ns()-t
                cp = c.request(9)
                complete = perf_counter_ns()-t
            with client(d,result) as reopened:
                check(reopened.initial["replayed"]==0, reopened.initial)
                reopened.request(3)
            verify_stream(src,result,changes)
            print("burst verified",size,run,"including checkpoint ms",complete/1e6,flush=True)
            meta = dict(rows=size, run=run, initial=initial, samples=records, cuts=c.jobs,
                        wall_ns=elapsed, complete_ns=complete, checkpoint=cp, **prefetch)
            (out/f"{size}-{run}.json").write_text(json.dumps(meta)+"\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out",type=Path,default=ROOT/"out/tree-wal-burst")
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--warm-index",action="store_true")
    args = p.parse_args()
    if args.warm_index:
        args.out = args.out.with_name(args.out.name+"-warm")
    args.out.mkdir(parents=True,exist_ok=True)
    for size in args.sizes:
        measure(size,args.out,args.warm_index)
