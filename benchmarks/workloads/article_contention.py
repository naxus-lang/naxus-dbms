"""Three clients at a barrier per statement. Run after article_background.py."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from threading import Barrier

from research.experiments.article_background import ARMS, OUT, SeparatePg, Shared
from benchmarks.workloads.article_index_bench import STATEMENTS, pg_one, operation, stats
from research.experiments.article_wal_probe import Native, cluster, load_native, load_pg, require, write
from tests.integration.check_articles import pack, row

N = 100000


def workload(c,start):
    gate = Barrier(3,timeout=30)
    # For a given key the only possible changes during a read are the
    # concurrent statement's old and new values. No next request until all arrive.
    def visible(j):
        if j<0:
            return pack([])
        (_,u,_),_ = operation(j,N)
        return pack([row(*u)] if u[1] else [])

    def reader(conn):
        samples = []
        for j in range(start,start+2100):
            (_,u,_),_ = operation(j,N)
            old,new = visible(j-N//1000),visible(j)
            for op in range(3):
                gate.wait()
                ns,data,*version = conn.query(u[0],u[0])
                before = old if op<2 else new
                after = old if op==0 else new
                require(data in (before,after),"reader saw an invalid row")
                if version:
                    delta = version[0]-(j*3+op)
                    require(delta in (0,1) and data==(before,after)[delta],"generation mismatch")
                if j>=start+100:
                    samples.append(ns)
        return samples

    def writer():
        samples = {k:[] for k in ("insert","update","delete")}
        for j in range(start,start+2100):
            (a,u,d),_ = operation(j,N)
            for i,(name,value) in enumerate(zip(samples,(a,u,(d,)))):
                gate.wait()
                if isinstance(c,SeparatePg):
                    ns = pg_one(c,name[:1].encode(),value)
                else:
                    item = row(*value) if i<2 else (struct.pack(">I",d),b"")
                    ns = c.apply((6+i,[item]))
                if j>=start+100:
                    samples[name].append(ns)
        return samples

    with ThreadPoolExecutor(max_workers=3) as pool:
        reads = [pool.submit(reader,r) for r in c.readers]
        result = pool.submit(writer).result()
        result["query"] = reads[0].result()+reads[1].result()
        return result


def measure(arms,folder,warm,prepare=None):
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    results = {k:[] for k in arms}
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG settings")
        load_pg(db,N,True)
        roots = [Path(tmp)/k for k in arms[:-1]]
        for root in roots:
            if prepare:
                prepare(root,N,folder)
            else:
                root.mkdir()
                load_native(Native(root),N)
        for epoch in range(2):
            initial = None
            for arm in arms[::1 if not epoch else -1]:
                with ExitStack() as stack:
                    if arm=="pg":
                        db.sql("CHECKPOINT")
                        c = SeparatePg(db,STATEMENTS)
                        stack.callback(c.close)
                    else:
                        c = Shared(Path(tmp)/arm,folder/arm)
                        stack.callback(c.kill)
                    if warm:
                        data = c.query(1,2147483647)[1]
                        if initial is None:
                            initial = data
                        require(initial==data,"warmup")
                    results[arm].append(workload(c,2100*epoch))
                    if arm!="pg":
                        c.sock.shutdown(1)
                        require(c.p.wait(timeout=30)==0,"close")
            verify_restart_for_singles(db,roots,(epoch+1)*2100)
    (folder/"concurrent.json").write_text(json.dumps(results))
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--require-pg",action="store_true")
    parser.add_argument("--report-only",action="store_true")
    parser.add_argument("--read",action="store_true",help="public cache comparison")
    parser.add_argument("--workers",action="store_true")
    parser.add_argument("--eager",action="store_true")
    parser.add_argument("--demand",choices=["packed","ranges","prefix"])
    args = parser.parse_args()
    if args.demand and (args.read or args.workers or args.eager):
        parser.error("--demand uses unprimed connections")
    if args.eager and not args.workers:
        parser.error("--eager requires --workers")
    if args.workers and not args.read:
        parser.error("--workers requires --read")
    arms,folder = ARMS,OUT
    prepare = None
    if args.demand:
        from research.cache.article_read import ARMS as arms, ROOT, prepare
        folder = ROOT/("out/article-demand-"+args.demand)
    if args.read:
        from research.cache.article_read import ARMS as arms, OUT as folder
        if args.workers:
            folder = folder.with_name("article-read-workers" if args.eager else "article-read-lazy")
    results = json.loads((folder/"concurrent.json").read_text()) if args.report_only else measure(arms,folder,args.read,prepare)
    rows = []
    for arm in arms:
        epochs = results[arm]
        for op in ("insert","update","delete","query"):
            require(len(epochs)==2 and all(len(e[op])==(12000 if op=="query" else 2000) for e in epochs),
                    "incomplete concurrency run")
            rows.append(dict(arm=arm,op=op,**stats(x for epoch in epochs for x in epoch[op])))
    write(folder/"concurrent.csv",rows)
    ref = {r["op"]:r for r in rows if r["arm"]=="pg"}
    slow = [(r["op"],k) for r in rows if r["arm"]==arms[1]
            for k in ("median_ms","p95_ms","p99_ms") if r[k]>ref[r["op"]][k]]
    print(len(slow),"/ 12",slow)
    if args.require_pg and slow:
        raise SystemExit(1)


def verify_restart_for_singles(db,roots,end):
    # Three commits per set, versus two per set in the mixed benchmark.
    from benchmarks.workloads.article_soak import audit
    model = {}
    for j in range(end):
        (a,u,d),_ = operation(j,N)
        model[a[0]],model[u[0]],model[d] = row(*a),row(*u),None
    for root in roots:
        audit(Native(root),db,N,3*end,model)


if __name__=="__main__":
    main()
