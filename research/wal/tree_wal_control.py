"""Isolated WAL-only control with the same per-batch checks as PostgreSQL."""
import csv
import json
from pathlib import Path
import struct
import sys
from tempfile import TemporaryDirectory

from benchmarks.workloads.compare_edits import BATCH, OPS, ROOT, SIZES, base, continuous, native, payload, wire
from benchmarks.workloads.compare_tree_wal import check, client, verify_stream
from research.wal.tree_pg_control import report


def trial(run):
    n = SIZES[-1]
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        src,batch,result = d/"base",d/"batch",d/"stream"
        base(src,n)
        native(d,"load-split",src,result)
        edits = {}
        records = []
        count = n
        with client(d,result) as c:
            for j,op in enumerate(OPS):
                for i,_,keys in continuous(n,op,run+j*100):
                    changed = payload(op,keys)[1]
                    edits.update(changed)
                    batch.write_bytes(wire(changed))
                    m = c.request(6+j)
                    count += {"insert":BATCH,"update":0,"delete":-BATCH}[op]
                    check(count==m["rows"],m)
                    batch.write_bytes(wire((k,struct.pack(">Q",k)) for k in sorted(keys)))
                    c.select(wire([] if op=="delete" else sorted(changed)))
                    records.append(dict(run=run,op=op,seq=i+1,**m))
                print("WAL only",run,op,flush=True)
            c.request(9)
        with client(d,result) as clean:
            check(clean.initial["replayed"]==0,clean.initial)
            clean.request(3)
        verify_stream(src,result,edits)
        (ROOT/f"out/tree-wal-control-{run}.json").write_text(
            json.dumps(dict(samples=records,cuts=c.jobs))+"\n")
        return records


if __name__=="__main__":
    dest = Path(sys.argv[1])
    rows = []
    for run in (1,2):
        if "--report" not in sys.argv:
            trial(run)
        data = json.loads((ROOT/f"out/tree-wal-control-{run}.json").read_text())
        for r in data["samples"]:
            r["overlap"] = int(any(k["start"]<=r["start"]<k["end"] for k in data["cuts"]))
            rows.append(r)
    report(rows,dest/"tree-wal-control.csv")
    with (dest/"tree-wal-control-events.csv").open("w",newline="") as f:
        for op in OPS:
            group = sorted([r for r in rows if r["op"]==op],key=lambda r:r["ns"])
            for rank,r in zip(("p99","max"),group[-2:]):
                row = dict(op=op,rank=rank,run=r["run"],seq=r["seq"],ms=r["ns"]/1e6,
                           overlap=r["overlap"],overlap_count=sum(x["overlap"] for x in group))
                for k in ("input","read","max_read","append","sync","join","launch","cpu"):
                    row[k+"_ms"] = r[k+"_ns"]/1e6
                if not f.tell():
                    writer = csv.DictWriter(f,row.keys(),lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)
