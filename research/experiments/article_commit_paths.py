"""Explain the path change without changing any acknowledgement boundary."""
from contextlib import ExitStack
import json
import struct
import socket
import subprocess as sp
from pathlib import Path
from tempfile import TemporaryDirectory
from statistics import median
from time import perf_counter_ns as now

from research.experiments.article_session import Session, build_session, Pg
from benchmarks.workloads.article_index_bench import (ROOT, pg_one, STATEMENTS, operation, cluster, load_native,
                                 load_pg, Native, row, audit, require, write)
from tests.regression.check_performance import results as check_kv
from tests.concurrency.check_transactions import block, pack
from benchmarks.workloads.compare_tree_wal import client,verify_stream
from benchmarks.workloads.compare_edits import base,native,OPS
from benchmarks.workloads.managed_probe import workload

OUT = ROOT/"out/article-commit/paths"
KV = ROOT/"out/path-compare/kv"
N = 100000
EXE = OUT/"session"
FIELDS = ("ns","wal","publication","wall")


def instrument(root, edit):
    group="src/engine/transaction/group.h"
    edit(group,"        checkpoint();\n        join_cut();", """        U logged=wal_clock();
        checkpoint();
        join_cut();
        U done=wal_clock();
        U span[2]={logged-transaction_start,done-logged};""")
    edit(group,"fwrite(ack,1,8,stdout)!=8 || fflush(stdout)",
         "fwrite(ack,1,8,stdout)!=8 || fwrite(span,sizeof span,1,stdout)!=1 || fflush(stdout)")


class Timed(Session):
    def __init__(self,root,cmd):
        self.sock,child=socket.socketpair()
        self.sock.settimeout(60)
        with child:
            self.p=sp.Popen([EXE,cmd],cwd=root,stdin=child,stdout=child,stderr=sp.DEVNULL)
        self.stream=self.sock.makefile("rb")
        try:
            self.version=struct.unpack(">QQ",self.read(16))
        except BaseException:
            self.kill()
            raise

    def submit(self,op,data):
        body=struct.pack(">QQ",*self.version)+block(struct.pack(">IB",1,op)+block(data))
        t=now()
        self.sock.sendall(b"\x06"+body)
        seq=struct.unpack(">Q",self.read(8))[0]
        wall=now()-t
        before,after=struct.unpack("=QQ",self.read(16))
        require(seq==self.version[1]+1 and wall>=before+after,"transaction")
        self.version=(self.version[0],seq)
        return dict(ns=before+after,wal=before,publication=after,wall=wall,seq=seq)


def sample(batch,path,run,op,values):
    return dict(batch=batch,path=path,run=run,op=op,**{k:values.get(k) for k in FIELDS})


def bulk(run):
    with TemporaryDirectory() as tmp:
        d=Path(tmp)
        src,batch,result=d/"base",d/"batch",d/"scan"
        base(src,N)
        native(d,"load-reuse",src,result)
        c=Timed(d,"tx-apply")
        try:
            records,changes=workload(N,run,batch,lambda j,op:c.submit(j+6,batch.read_bytes()),None)
        finally:
            c.kill()
        v,data,_=Native(d).view(b"\x03")
        require(v[1]==150,"audit")
        result.write_bytes(data)
        verify_stream(src,result,changes)
        for rec in records:
            yield sample(1000,'tx-apply',run,rec['op'],rec)
        for engine,name in [('elastic','wal-elastic'),('pg-burst','PG-KV')]:
            prior=json.loads((KV/f'Darwin-{N}-{run}-{engine}.json').read_text())
            for rec in prior['samples']:
                ns=rec['ns']-rec.get('input_ns',0)
                yield sample(1000,name,run,rec['op'],dict(ns=ns))


def workload_one(run,path,db,root):
    model={}
    nx=Native(root)
    pg=path.startswith("PG")
    with ExitStack() as stack:
        if pg:
            db.sql("DROP TABLE IF EXISTS articles")
            load_pg(db,N,path=="PG-index")
            db.sql("CHECKPOINT")
            c=Pg(db,STATEMENTS)
            stack.callback(c.close)
        else:
            load_native(nx,N,path=="article-index")
            if path=="wal-elastic":
                c=stack.enter_context(client(root,root/"stream","wal-elastic"))
            else:
                c=Timed(root,"tx-apply" if path=="tx-apply" else "article-apply")
                stack.callback(c.kill)
        for j in range(1200):
            (a,u,d),_=operation(j,N)
            model[a[0]],model[u[0]],model[d]=row(*a),row(*u),None
            for i,item in enumerate((a,u,(d,))):
                if pg:
                    m=dict(wall=pg_one(c,STATEMENTS[i][0],item))
                else:
                    data=pack([row(*item) if i<2 else (struct.pack(">I",d),b"")])
                    if path=="wal-elastic":
                        (root/"batch").write_bytes(data)
                        ans=c.request(6+i)
                        require(ans["seq"]==3*j+i+1,"seq")
                        m=dict(ns=ans["ns"]-ans["input_ns"])
                    else:
                        m=c.submit(6+i,data)
                if j>=200:
                    yield sample(1,path,run,OPS[i],m)
        if path=="wal-elastic":
            c.request(9)
    if pg:
        audit(None,db,N,3600,model)
    else:
        keys=sorted(model)
        req=pack((struct.pack(">I",k),)*2 for k in keys)
        v,data,_=nx.view(b"\x04"+block(req))
        require(v[1]==3600 and data==pack(model[k] for k in keys if model[k]),"one audit")
    print(run,path,"OK",flush=True)


def main():
    for engine in ("elastic","pg-burst"):
        check_kv(KV,N,engine)
    OUT.mkdir(parents=True,exist_ok=True)
    build_session(destination=EXE,instrument=instrument)
    results = []
    for r in (1,2):
        results.extend(bulk(r))
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    with cluster.cluster() as db:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG settings")
        paths = ["wal-elastic","tx-apply","article-plain","article-index","PG-index","PG-plain"]
        for r in (1,2):
            for path in paths if r==1 else paths[::-1]:
                with TemporaryDirectory() as d:
                    results.extend(workload_one(r,path,db,Path(d)))

    write(OUT/"raw.csv",results)
    rows = []
    for batch,path in sorted({(x["batch"],x["path"]) for x in results}):
        for op in OPS:
            group = [x for x in results if (x["batch"],x["path"],x["op"])==(batch,path,op)]
            require(len(group)==(2000 if batch==1 else 100),(batch,path,op))
            rec = dict(batch=batch,path=path,op=op,samples=len(group))
            for k in FIELDS:
                rec[k+"_us"] = (round(median(x[k] for x in group)/1000,3)
                                if group[0][k] is not None else "")
            rec["publication_pct"] = (round(median(100*x["publication"]/x["ns"] for x in group),3)
                                      if group[0]["publication"] is not None else "")
            rows.append(rec)
    write(OUT/"summary.csv",rows)


if __name__=="__main__":
    main()
