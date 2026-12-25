"""Compare serial and overlapping checkpoints with independent reader sockets."""
import argparse
from contextlib import ExitStack
import json
import os
import socket
import struct
import subprocess as sp
from time import perf_counter_ns as now

from research.experiments.article_wal_probe import (ROOT, Pg, Session, build_session, cluster, deferred, metrics_for,
                               require, run, write, cut_distribution)
from tests.integration.check_articles import request

OUT = ROOT/"out/article-background"
ARMS = ("serial","background","pg")


def peers(root,edit,background=True):
    deferred(root,edit)
    g = "src/engine/transaction/group.h"
    edit(g,"static int receive_bytes", (ROOT/"research/experiments/article_peers.h").read_text()+"\nstatic int receive_bytes")
    edit(g,"read(STDIN_FILENO,p,n)","read(request_fd,p,n)")
    edit(g,"if (!receive_bytes(h,1,1)) return 0;\n        if (h[0]==5) {","""for (;;) {
            select_peer();
            if (receive_bytes(h,1,1)) break;
            if (request_fd==STDIN_FILENO) return 0;
            for (int i=1; i<3; ++i)
                if (peers[i].fd==request_fd) peers[i].fd = -1;
        }
        if (request_fd!=STDIN_FILENO) {
            if (h[0]!=5) exit(2);
            unsigned char generation[8];
            pack(generation,8,seq);
            if (fwrite(generation,1,8,stdout)!=8) exit(7);""")
    if background:
        # The worker owns the frozen generation only. checkpoint() joins
        # the previous worker before reusing either arena or its log.
        edit(g,"if (bytes<4 || frozen)","if (bytes<4)")
        edit(g,"            checkpoint();\n            join_cut();","            checkpoint();")


class Reader:
    def __init__(self,sock):
        self.sock = sock
        sock.settimeout(60)
        self.stream = sock.makefile("rb")

    def query(self,lo,hi):
        req = request(0,lo,hi)
        t = now()
        self.sock.sendall(req)
        seq,prefix,size = struct.unpack(">Q19sI",self.stream.read(31))
        data = self.stream.read(size+2)
        require(len(data)==size+2,"reader EOF")
        return now()-t,prefix+data,seq

    def close(self):
        self.stream.close()
        self.sock.close()


class Shared(Session):
    reader_class = Reader

    def __init__(self,root,exe):
        self.index = 0
        self.readers = []
        with ExitStack() as stack:
            self.sock,child = socket.socketpair()
            stack.enter_context(child)
            children = []
            for _ in range(2):
                parent,peer = socket.socketpair()
                self.readers.append(self.reader_class(parent))
                children.append(stack.enter_context(peer).fileno())
            self.p = sp.Popen([exe,"article-apply"],cwd=root,stdin=child,stdout=child,
                              stderr=sp.DEVNULL,pass_fds=children,
                              env=dict(os.environ,NX_READER_A=str(children[0]),NX_READER_B=str(children[1])))
        self.sock.settimeout(60)
        self.stream = self.sock.makefile("rb")
        try:
            self.version = struct.unpack(">QQ",self.read(16))
        except Exception:
            self.kill()
            raise

    def query(self,lo,hi):
        ns,data,seq = self.readers[self.index].query(lo,hi)
        self.index ^= 1
        require(seq==self.version[1],"stale generation")
        return ns,data

    def kill(self):
        super().kill()
        for c in self.readers:
            c.close()


class SeparatePg(Pg):
    def __init__(self,db,statements):
        super().__init__(db,statements)
        self.readers = [Pg(db),Pg(db)]
        self.index = 0

    def query(self,lo,hi):
        result = self.readers[self.index].query(lo,hi)
        self.index ^= 1
        return result

    def close(self):
        for c in self.readers:
            c.close()
        super().close()


def main():
    p = argparse.ArgumentParser()
    sizes = [100000,1000000,10000000]
    p.add_argument("--sizes",type=int,nargs="+",choices=sizes,default=sizes)
    p.add_argument("--rounds",type=int,default=159)
    p.add_argument("--report-only",action="store_true")
    p.add_argument("--require-pg",action="store_true")
    a = p.parse_args()
    require(a.rounds>0,"rounds")
    require(not any(k.startswith(("NX_WAL_","NX_INDEX_","NX_BULK_")) for k in os.environ),"tuning")
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    OUT.mkdir(parents=True,exist_ok=True)
    if not a.report_only:
        for name in ARMS[:-1]:
            build_session(ROOT,OUT/name,lambda root,edit:peers(root,edit,name=="background"))
    metrics,drains,cuts = [],[],[]
    for n in a.sizes:
        path = OUT/f"{n}-{a.rounds}.json"
        if a.report_only:
            data,flush = json.loads(path.read_text())
        else:
            data,flush = run(n,a.rounds,arms=ARMS,folder=OUT,session=Shared,pg=SeparatePg)
            path.write_text(json.dumps([data,flush]))
        require(len(data)==24 and all(len(r[k])==a.rounds for r in data for k in ARMS),"counts")
        metrics.extend(metrics_for(n,data,ARMS))
        for arm in ARMS[:-1]:
            cuts.extend(dict(arm=arm,**x) for x in cut_distribution(n,data,a.rounds,arm))
        drains.extend(flush)
        for tag,rows in (("cuts",cuts),("operations",metrics),("drain",drains)):
            write(OUT/f"{tag}-{a.rounds}.csv",rows)
    ref = {(r["rows"],r["op"]):r for r in metrics if r["arm"]=="pg"}
    slow = [(r["rows"],r["op"],k) for r in metrics if r["arm"]=="background"
            for k in ("median_us","p95_us","p99_us") if r[k]>ref[r["rows"],r["op"]][k]]
    print(len(slow),"/",3*len(ref),slow)
    if a.require_pg and slow:
        raise SystemExit(1)


if __name__=="__main__":
    main()
