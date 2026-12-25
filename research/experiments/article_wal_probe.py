"""Isolated NXA experiment. Run only on newly created private article tables."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now

from research.experiments.article_head_bench import (ROOT, Pg, Session, STATEMENTS, Native, block, build_session,
                                clone_table, cluster, load_native, load_pg, metrics_for,
                                require, verify_restart, write)
from benchmarks.workloads.article_soak import stats

OUT = ROOT/"out/article-wal"
ARMS = ("current","wal64","pg")


def deferred(root,edit):
    g = "src/engine/transaction/group.h"
    # Keep one record and one WAL fsync per transaction. One bounded arena,
    # synchronous writeback every 64 transactions, never two dirty segments.
    edit(g,"bytes<4 || active->length || frozen","bytes<4 || frozen")
    edit(g,"        checkpoint();\n        join_cut();","""        if (seq-active->base>=64 || active->length+generation_folded>=CUT ||
            active->log_bytes>=CUT) {
            checkpoint();
            join_cut();
        }""")
    edit("src/engine/wal/tree-wal.h",'if (elastic) return "NWR5";','if (elastic) return "NWX1";')
    edit("src/engine/wal/tree-wal.h","if (managed_wal) {\n        if (article_index",
         "if (!article_index || pair_fd>=0 || !session) return 2;\n    if (managed_wal) {\n        if (article_index")
    edit("src/engine/wal/tree-wal.h","if (!k) {\n            join_cut();","if (!k) {\n            checkpoint();\n            join_cut();")
    # Preserve the regular tx-view protocol for an independent reader/recovery.
    edit("src/engine/wal/tree-wal.h","if (fwrite(hello,1,16,stdout)!=16 || fflush(stdout))",
         "if (session==TX_APPLY && (fwrite(hello,1,16,stdout)!=16 || fflush(stdout)))")
    edit("examples/articles/output.h","if (score==96) {","if (session==TX_APPLY && score==96) {")
    # Once a generation is sealed, a pinned older reader still prevents reuse.
    edit("src/engine/wal/wal-pages.h","    original = count;","    original = count;\n    if (pinned) cursor = original;")


def compile_sessions():
    OUT.mkdir(parents=True,exist_ok=True)
    build_session(ROOT,OUT/"current")
    build_session(ROOT,OUT/"wal64",deferred)


def run(n,rounds,*,arms=ARMS,folder=OUT,session=Session,pg=Pg,prime=None,prepare=None):
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG settings")
        seed = Path(tmp)/"seed"
        seed.mkdir()
        if prepare is None:
            load_native(Native(seed),n)
        load_pg(db,n,True)
        roots = [Path(tmp)/k for k in arms[:-1]]
        # Reverse allocation order in the odd-length sensitivity run.
        for root in roots[::-1 if rounds%2 else 1]:
            if prepare is None:
                clone_table(seed,root)
            else:
                prepare(root,n,folder)
        data, drains, start = [],[],0
        for epoch in range(2):
            with ExitStack() as stack:
                clients = {}
                for root in roots:
                    c = clients[root.name] = session(root,folder/root.name)
                    stack.callback(c.kill)
                    require(c.version[1]==2*start,"wrong handoff")
                clients["pg"] = pg(db,STATEMENTS)
                stack.callback(clients["pg"].close)
                db.sql("CHECKPOINT")
                if prime:
                    drains.extend(prime(clients,n,epoch))
                for b in range(-1,12):
                    size = rounds if b>=0 else 50
                    order = arms if (epoch+b//3)%2==0 else arms[::-1]
                    shift = b%3
                    results,expected = {},None
                    for arm in order[shift:]+order[:shift]:
                        results[arm],answers = block(clients[arm],n,start,size)
                        if expected is None:
                            expected = answers
                        require(answers==expected,(n,epoch,b,arm))
                    if b>=0:
                        data.append(results)
                    start += 2*size
                for arm in arms[::1 if not epoch else -1]:
                    t = now()
                    if arm=="pg":
                        db.sql("CHECKPOINT")
                    else:
                        c = clients[arm]
                        c.sock.shutdown(1)
                        require(c.p.wait(timeout=60)==0,"close")
                    drains.append(dict(rows=n,epoch=epoch+1,arm=arm,wall_ms=(now()-t)/1e6))
            for root in roots:
                require(all(not f.stat().st_size for f in (root/"wal.d").iterdir()),"WAL outstanding")
            verify_restart(db,roots,n,start)
            print(n,epoch,"verified",2*start,flush=True)
        return data,drains


def cut_distribution(n,data,rounds,arm="wal64"):
    # In this small-row workload the 32 MiB guard is never approached.
    # Each epoch starts with 50 warm-up sets and an empty WAL.
    for op,index in (("insert",0),("update",1),("delete",2),("compound",4)):
        times = []
        for b,r in enumerate(data):
            base = 200+(b%12)*4*rounds
            for j,s in enumerate(r[arm]):
                step = 3*j+index+1 if index<3 else 3*rounds+j+1
                times.append((s[index],(base+step)%64==0))
        for target in (False,True):
            group = [ns for ns,cut in times if cut==target]
            if group:
                yield dict(rows=n,op=op,scheduled_cut=int(target),
                           **stats(group),slowest_one_percent=sum(c==target for _,c in
                           sorted(times,reverse=True)[:len(times)//100]))


def main():
    p = argparse.ArgumentParser()
    sizes = [100000,1000000,10000000]
    p.add_argument("--sizes",type=int,nargs="+",choices=sizes,default=sizes)
    p.add_argument("--rounds",type=int,default=160)
    p.add_argument("--report-only",action="store_true")
    p.add_argument("--require-pg",action="store_true")
    a = p.parse_args()
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    if not a.report_only:
        compile_sessions()
    require(a.rounds>0,"rounds")
    metrics,drains,cuts = [],[],[]
    for n in a.sizes:
        path = OUT/f"{n}-{a.rounds}.json"
        if a.report_only:
            data,flush = json.loads(path.read_text())
        else:
            data,flush = run(n,a.rounds)
            path.write_text(json.dumps([data,flush]))
        require(len(data)==24 and all(len(r[k])==a.rounds for r in data for k in ARMS),"counts")
        metrics.extend(metrics_for(n,data,ARMS))
        cuts.extend(cut_distribution(n,data,a.rounds))
        drains.extend(flush)
        write(OUT/f"cuts-{a.rounds}.csv",cuts)
        write(OUT/f"operations-{a.rounds}.csv",metrics)
        write(OUT/f"drain-{a.rounds}.csv",drains)
    ref = {(r["rows"],r["op"]):r for r in metrics if r["arm"]=="pg"}
    slow = [(r["rows"],r["op"],k) for r in metrics if r["arm"]=="wal64"
            for k in ("median_us","p95_us","p99_us") if r[k]>ref[r["rows"],r["op"]][k]]
    print(len(slow),"/",3*len(ref),slow)
    if a.require_pg and slow:
        raise SystemExit(1)


if __name__=="__main__":
    main()
