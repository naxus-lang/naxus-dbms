"""Same cumulative 10M sequence without either of the other trees on disk."""
import csv
import json
from pathlib import Path
import sys

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare_edits import OPS, ROOT, SERIES, SIZES, base, continuous, payload, postgres, verify_keys, wire
from benchmarks.workloads.compare_tree_wal import check, prepare_pg, verify_stream
from tools.reporting.report_tree_wal import stats


def trial(run):
    n = SIZES[-1]
    with cluster() as db:
        d = db.root
        src, batch, output = d/"base",d/"batch",d/"verify"
        base(src,n)
        settings = prepare_pg(db,src)
        paired = json.loads((ROOT/f"out/tree-wal/{n}-{run}.json").read_text())
        check(settings==paired["pg"],settings)
        edits = {}
        records = []
        for j,op in enumerate(OPS):
            for i,_,keys in continuous(n,op,run+j*100):
                changed = payload(op,keys)[1]
                edits.update(changed)
                batch.write_bytes(wire(changed))
                m = postgres(db,op,batch)
                verify_keys(db,True,output,keys,[] if op=="delete" else sorted(changed))
                records.append(dict(run=run,op=op,seq=i+1,ns=m["ns"]))
            print("PG only",run,op,flush=True)
        db.sql("CHECKPOINT")
        db.ctl("-m","fast","restart")
        db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{output}' (FORMAT binary)")
        verify_stream(src,output,edits)
        return records


def report(samples, path):
    with path.open("w",newline="") as f:
        for op in OPS:
            for run in (1,2,0):
                group = [r["ns"] for r in samples if r["op"]==op and (not run or r["run"]==run)]
                check(len(group)==(SERIES if run else 2*SERIES),op)
                row = dict(rows=SIZES[-1],op=op,run=run or "both",**stats(group))
                if not f.tell():
                    writer = csv.DictWriter(f,row.keys(),lineterminator="\n")
                    writer.writeheader()
                writer.writerow(row)


if __name__=="__main__":
    samples = []
    for run in (1,2):
        series = trial(run)
        (ROOT/f"out/tree-pg-{run}.json").write_text(json.dumps(series)+"\n")
        samples.extend(series)
    report(samples,Path(sys.argv[1])/"tree-wal-pg-control.csv")
