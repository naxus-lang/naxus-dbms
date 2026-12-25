"""Control for changes to PostgreSQL WAL caused by the post-crash audit."""
from benchmarks.workloads.article_soak import (OUT, cluster, measure, operation, restart_pg, Pg, audit,
                          row, pack, require, stats)
from benchmarks.workloads.article_regression import BODY, SIZES, load_pg


def lsn(db):
    return int(db.sql("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')"))


def trial(db, n, out):
    load_pg(db, n, True)
    model = {}
    for epoch in range(4):
        j0 = epoch*30000
        expected = []
        for j in range(j0, j0+30000):
            (add,change,delete), (lo,hi) = operation(j,n)
            model[add[0]], model[change[0]], model[delete] = row(*add),row(*change),None
            matches = []
            for key in range(lo+999, hi+1, 1000):
                for i in (key-1,key):
                    x = model.get(i)
                    if i not in model and i == key:
                        x = row(i, 1, i%97, 0, BODY.encode())
                    if x and x[1][0]:
                        matches.append(x)
            expected.append(pack(sorted(matches,key=lambda x:(-x[1][1],x[0]))))
        db.sql("CHECKPOINT")
        before = lsn(db)
        master = int((db.pg/"postmaster.pid").read_text().splitlines()[0])
        c = Pg(db)
        try:
            it = measure(c, master, n, j0, 30000, 500)
            actual = [next(it) for _ in range(30000)]
            sample = next(it)
            require(actual == expected, "PG replay wrong results")
            after = lsn(db)
            restart, data, log = restart_pg(db,(add[0],add[0]))
            require(data == pack([row(*add)]), "recovery")
        finally:
            c.close()
        check_start = lsn(db)
        mid = []
        audit(None,db,n,j0+30000,model,lambda:mid.append(lsn(db)))
        check_end = lsn(db)
        for i,op in enumerate(("commit","query")):
            out.append(dict(rows=n,epoch=epoch+1,op=op,work_wal=after-before,
                            audit_wal=check_end-check_start,read_wal=mid[0]-check_start,
                            count_wal=check_end-mid[0],restart_ms=restart/1e6,
                            **stats(x[i] for x in sample["samples"]),log=" / ".join(log)))
        print(n, epoch+1, "work", after-before, "audit", check_end-check_start,
              "restart", restart/1e6, log, flush=True)


if __name__ == "__main__":
    from tools.reporting.report_article_soak import write
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    OUT.mkdir(parents=True,exist_ok=True)
    results = []
    for n in SIZES:
        with cluster.cluster() as db:
            trial(db,n,results)
        write(OUT/"article-recovery.csv",results)
