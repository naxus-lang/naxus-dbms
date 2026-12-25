"""Repeat the paired sync probe with the original two PostgreSQL phases."""
import argparse
import json
import os
from pathlib import Path

from benchmarks.workloads.article_index_bench import STATEMENTS, Pg, Native, cluster, audit, load_pg, measure, operation, row, require
from research.experiments.article_sync_probe import OUT, build_pair, run
from tools.reporting.report_article_sync import report


class Peer:
    def __init__(self,db,n,rounds):
        self.db, self.n, self.rounds = db,n,rounds
        self.model, self.answers, self.samples = {}, [], []

    def pg_epoch(self, start):
        conn=Pg(self.db,STATEMENTS)
        try:
            values,self.expected=measure(conn,self.n,start,2*self.rounds,0)
            self.samples.extend(values)
        finally:
            conn.close()
        print(self.n,"PG",start,flush=True)

    def before(self, epoch):
        if epoch in (0,2):
            self.db.sql("CHECKPOINT")
        if epoch==2:
            self.pg_epoch(epoch*self.rounds)

    def after(self, epoch, answers, roots):
        self.answers.extend(answers)
        if epoch==1:
            self.pg_epoch(0)
        if epoch in (1,3):
            require(self.answers==self.expected,"PG query")
            self.answers.clear()
            end=(epoch+1)*self.rounds
            for j in range(end-2*self.rounds,end):
                (a,u,d),_=operation(j,self.n)
                self.model[a[0]],self.model[u[0]],self.model[d]=row(*a),row(*u),None
            audit(Native(roots[0]),self.db,self.n,3*end,self.model)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--previous",type=Path)
    p.add_argument("--sizes",nargs="+",type=int,choices=(100000,1000000,10000000),default=[10000000])
    p.add_argument("--rounds",type=int,default=2500)
    a=p.parse_args()
    require(a.rounds>=200 and a.rounds%100==0,"blocks of 100")
    require(not any(k.startswith(("NX_WAL_","NX_INDEX_","NX_BULK_")) for k in os.environ),"non-default tuning")
    build_pair(a.previous)
    cluster.CONFIG+="\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    for n in a.sizes:
        with cluster.cluster() as db:
            require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                           "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                           "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG config")
            load_pg(db,n,True)
            peer=Peer(db,n,a.rounds)
            samples=run(n,a.rounds,False,peer)
            (OUT/f"{n}-{a.rounds}-pg.json").write_text(json.dumps(samples))
            (OUT/f"{n}-{a.rounds}-peer.json").write_text(json.dumps(peer.samples))
    report(a.sizes,a.rounds,False,True)
