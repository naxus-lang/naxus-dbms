"""Restart after the same acknowledged write stream on private test instances."""
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now

from research.experiments.article_background import OUT, Shared, SeparatePg
from benchmarks.workloads.article_index_bench import STATEMENTS, audit, operation, row
from tests.integration.check_articles import pack
from benchmarks.workloads.article_soak import restart_pg
from research.experiments.article_wal_probe import Native, cluster, load_native, load_pg, require, write

N = 100000
COUNT = 1023


def trial(db,root):
    nx = Native(root)
    load_native(nx,N)
    load_pg(db,N,True)
    model,results = {},[]
    for epoch in range(4):
        db.sql("CHECKPOINT")
        start = epoch*COUNT
        first = None
        for name in (("pg","background") if epoch%2 else ("background","pg")):
            pg = name=="pg"
            c = SeparatePg(db,STATEMENTS) if pg else Shared(root,OUT/name)
            replies = []
            try:
                for j in range(start,start+COUNT):
                    (a,u,d),bounds = operation(j,N)
                    c.write(a,u,d)
                    replies.append(c.query(*bounds)[1])
                    model[a[0]],model[u[0]],model[d] = row(*a),row(*u),None
                point = (a[0],a[0])
                if pg:
                    elapsed,data,log = restart_pg(db,point)
                    require(any("redo done" in line for line in log),"PG redo")
                    pending = None
                else:
                    version = c.version
                    c.kill()
                    c = None
                    head = (root/"tree.nxb").read_bytes()
                    pending = version[1]-int.from_bytes(head[84:92],"big")
                    require(pending>=63,"unexpected cut")
                    t = now()
                    c = Shared(root,OUT/name)
                    data = c.query(*point)[1]
                    elapsed = now()-t
                    require(c.version==version,"restart version")
                    c.sock.shutdown(1)
                    require(c.p.wait(timeout=30)==0,"close")
                require(data==pack([row(*a)]),"missing last insert")
                if first is None:
                    first = replies
                else:
                    require(replies==first,"reader mismatch")
                results.append(dict(epoch=epoch+1,arm=name,transactions=COUNT,
                                    pending=pending,restart_to_read_ms=elapsed/1e6))
            finally:
                if pg:
                    c.close()
                elif c is not None:
                    c.kill()
        audit(nx,db,N,start+COUNT,model)
        print(epoch+1,"verified",start+COUNT,flush=True)
    write(OUT/"recovery.csv",results)


if __name__=="__main__":
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG settings")
        trial(db,Path(tmp))
