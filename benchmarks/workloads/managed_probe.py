"""Run each engine alone. Identical binary batches, key checks and restart audit."""
import argparse
import json
from pathlib import Path
from time import perf_counter_ns

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare_edits import BATCH, OPS, ROOT, SIZES, base, continuous, payload, postgres, verify_keys, wire
from benchmarks.workloads.compare_tree_wal import check, prepare_pg, verify_stream
from research.wal.wal_probe import snapshot, delta


def workload(n, run, batch, apply, verify):
    count = n
    edits, records = {}, []
    for j,op in enumerate(OPS):
        for i,_,keys in continuous(n,op,run+j*100):
            changes = payload(op,keys)[1]
            edits.update(changes)
            batch.write_bytes(wire(changes))
            count += {"insert":BATCH,"update":0,"delete":-BATCH}[op]
            m = apply(j,op)
            check(m.get("rows",count)==count,m)
            if verify:
                m["check"] = verify(keys,[] if op=="delete" else sorted(changes))
            if "seq" in m:
                m["tx"] = m.pop("seq")
                check(m["tx"]==len(records)+1,"sequence")
            records.append(dict(op=op,seq=i+1,**m))
        print(n,run,op,count,flush=True)
    return records,edits


def pg_trial(n,run,burst=False,*,observe=True,workload=workload):
    with cluster() as db:
        d = db.root
        src,batch,result = d/"base",d/"batch",d/"verify"
        base(src,n)
        settings = prepare_pg(db,src)
        size = "select pg_total_relation_size('kv')"
        initial = int(db.sql(size))
        first = snapshot(db)
        def verify(keys,want):
            verify_keys(db,True,result,keys,want)
            return len(want)
        watch = None
        if burst and observe:
            from tools.profiling.io_watch import Watch
            watch = Watch()
            watch.start(d,db.pg/db.sql("SELECT pg_relation_filepath('kv')"))
        t = perf_counter_ns()
        records,edits = workload(n,run,batch,lambda j,op:postgres(db,op,batch),None if burst else verify)
        wall = perf_counter_ns()-t
        cp = db.timed("CHECKPOINT;")
        if watch:
            watch.stop()
        io = delta(first,snapshot(db))
        final = int(db.sql(size))
        db.ctl("-m","fast","restart")
        db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{result}' (FORMAT binary)")
        verify_stream(src,result,edits)
        return dict(pg=settings,initial=initial,final=final,samples=records,wall_ns=wall,
                    checkpoint=cp,io=io,watch=watch.trace if watch else None)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("engine",choices=["pg","pg-burst","managed","prior","unpaced","uncached","whole","burst"])
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--runs",type=int,nargs="+",choices=(1,2),default=(1,2))
    p.add_argument("--out",type=Path,default=ROOT/"out/managed-wal")
    args = p.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    for run in args.runs:
        for n in args.sizes:
            print("start",args.engine,n,run,flush=True)
            if args.engine in ("pg","pg-burst"):
                row = pg_trial(n,run,args.engine=="pg-burst")
            else:
                from benchmarks.workloads.managed_native import native_trial
                row = native_trial(n,run,args.engine,workload)
            row.update(rows=n,run=run,engine=args.engine)
            (args.out/f"{args.engine}-{n}-{run}.json").write_text(json.dumps(row)+"\n")
            print("verified",args.engine,n,run,flush=True)
