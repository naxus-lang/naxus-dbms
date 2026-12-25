"""Compare individual durable article writes and reads on persistent connections."""
import argparse
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now, time_ns

from benchmarks.workloads.article_regression import ROOT, SIZES, Native, load_native, load_pg, row, require
from research.experiments.article_session import EXE, Pg, Session, build_session, clear, count, full_rebuild
from benchmarks.workloads.article_soak import cluster, operation, audit, stats
from tools.reporting.report_article_soak import write

DEST = ROOT/"out/article-index"
STATEMENTS = [
    (b"i", b"INSERT INTO articles VALUES($1,$2,$3,$4,$5) RETURNING id"),
    (b"u", b"UPDATE articles SET published=$2,score=$3,revision=$4,body=$5 WHERE id=$1 RETURNING id"),
    (b"d", b"DELETE FROM articles WHERE id=$1 RETURNING id")]
OPS = ("insert","update","delete","query")


def pg_one(c, name, record):
    args = [struct.pack(">"+t, x) for t,x in zip("IhhI", record)]
    if len(record)>1:
        args.append(record[4])
    ns, result = c.run(name, args)
    require(count(result)==1, name)
    clear(result)
    return ns


def measure(c, n, start, rounds, warm):
    samples, replies = [], []
    before = time_ns()-now()
    for j in range(start,start+rounds):
        (add,change,delete), bounds = operation(j,n)
        if isinstance(c, Pg):
            i = pg_one(c,b"i",add)
            u = pg_one(c,b"u",change)
            d = pg_one(c,b"d",(delete,))
        else:
            i = c.apply((6,[row(*add)]))
            u = c.apply((7,[row(*change)]))
            d = c.apply((8,[(struct.pack(">I",delete),b"")]))
        r, data = c.query(*bounds)
        replies.append(data)
        if j>=start+warm:
            samples.append((i,u,d,r))
    require(abs(time_ns()-now()-before)<2_000_000_000, "sleep during measurement")
    return samples,replies


def pair(n, rounds, indexed, previous, rebuild=False, session=Session):
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')") == "on|on|on|fsync|64MB",
                "PG durability or buffer configuration")
        nx = Native(Path(tmp))
        exe = EXE
        if (previous or rebuild) and not indexed:
            if previous:
                nx.exe = previous/"old"
            exe = DEST/"previous"
        load_pg(db,n,indexed or rebuild)
        load_native(nx,n,indexed or rebuild or previous is not None)
        tag = "indexed" if indexed else ("rebuild" if rebuild else "plain")
        print(n, tag, "loaded", flush=True)
        results, model = [], {}
        for epoch in range(2):
            start = rounds*epoch
            db.sql("CHECKPOINT")
            trials = {}
            replies = {}
            for engine in (("nx","pg") if epoch==0 else ("pg","nx")):
                conn = session(nx.root,exe) if engine=="nx" else Pg(db, STATEMENTS)
                try:
                    trials[engine], replies[engine] = measure(conn,n,start,rounds,min(250,rounds//10))
                finally:
                    if engine=="nx":
                        conn.kill()
                    else:
                        conn.close()
            require(replies["nx"]==replies["pg"],(n,tag,epoch))
            for j in range(start,start+rounds):
                (add,change,delete), _ = operation(j,n)
                model[add[0]],model[change[0]],model[delete] = row(*add),row(*change),None
            audit(nx,db,n,(start+rounds)*3,model)
            print(n,tag,epoch,"audit OK",flush=True)
            results.append(trials)
        return results


def main():
    global DEST
    p = argparse.ArgumentParser()
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--rounds",type=int,default=5000)
    p.add_argument("--previous",type=Path,help="saved pre-index bulk source and Release binary named old")
    p.add_argument("--rebuild",action="store_true",help="compare NXA rebuild vs delta with partial indexes in both PG trials")
    args = p.parse_args()
    if args.rebuild:
        DEST = ROOT/"out/article-delta"
    require(args.rounds>=10,args.rounds)
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    DEST.mkdir(parents=True,exist_ok=True)
    previous = args.previous.resolve() if args.previous else None
    if previous:
        build_session(previous,DEST/"previous")
    elif args.rebuild:
        build_session(ROOT,DEST/"previous",full_rebuild)
    build_session()
    rows,failed = [],[]
    for n in args.sizes:
        layouts = {}
        for indexed in ((True,False) if n==1000000 else (False,True)):
            data = pair(n,args.rounds,indexed,previous,args.rebuild)
            tag = "indexed" if indexed else ("previous" if previous else "plain")
            if args.rebuild:
                tag = "delta" if indexed else "rebuild"
            (DEST/f"{n}-{args.rounds}-{tag}.json").write_text(json.dumps(data)+"\n")
            for j,op in enumerate(OPS):
                metrics = {}
                for k in ("nx","pg"):
                    for epoch,series in enumerate(([data[0]],[data[1]],data)):
                        result = stats(x[j] for d in series for x in d[k])
                        rows.append(dict(rows=n,layout=tag,engine=k,epoch=epoch+1 if epoch<2 else "all",
                                         operation=op,**result))
                    metrics[k] = result
                layouts[tag,op] = metrics["nx"]
                print(n,tag,op,*(round(x["p99_ms"],4) for x in metrics.values()),flush=True)
                if indexed:
                    for key in ("median_ms","p95_ms","p99_ms"):
                        if metrics["nx"][key] > metrics["pg"][key]:
                            failed.append((n,op,key,"PostgreSQL"))
            write(DEST/f"operations-{args.rounds}.csv",rows)
        if args.rebuild:
            for op in OPS:
                for key in ("median_ms","p95_ms","p99_ms"):
                    if layouts["delta",op][key] > layouts["rebuild",op][key]:
                        failed.append((n,op,key,"rebuild"))
    if failed:
        raise SystemExit(f"slower indexed samples: {failed}")


if __name__=="__main__":
    main()
