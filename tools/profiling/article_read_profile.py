"""Match client and Native phase timestamps on macOS (mach_absolute_time)."""
import argparse
import json
from math import ceil
from pathlib import Path
from statistics import median
import struct
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now

from research.experiments.article_background import Reader, Shared, peers, request
from benchmarks.workloads.article_contention import workload
from research.experiments.article_wal_probe import ROOT, Native, block, build_session, load_native, require, write

OUT = ROOT/"out/article-read"
TRACE = struct.Struct("=7Q")


def instrument(root,edit):
    edit("src/engine/wal/tree-wal.h","static U wal_clock(void);",
         "static U polling, received, body_ns, body_calls;\nstatic U wal_clock(void);")
    edit("src/engine/transaction/group.h","if (poll(peers,3,-1)<0)", "polling = wal_clock();\n        if (poll(peers,3,-1)<0)")
    edit("src/engine/transaction/group.h","if (h[0]!=5) exit(2);",
         "if (h[0]!=5) exit(2);\n            received = wal_clock(); body_ns = body_calls = 0;")
    edit("src/platform/common/io.c","    if (s == 36) {","    if (s == 36) {\n        U prior = times.fetch, calls = times.calls;")
    edit("src/platform/common/io.c","        next_read = offset+bytes;",
         "        next_read = offset+bytes;\n        body_ns += times.fetch-prior; body_calls += times.calls-calls;")
    marker = "if (session==TX_APPLY && score==96) {"
    edit("examples/articles/output.h",marker,marker+"""
        U diag[7] = {received,wal_clock(),times.fetch,body_ns,times.calls,body_calls,polling};
        if (fwrite(diag,sizeof diag,1,stdout)!=1) exit(7);""")


class Timed(Reader):
    def __init__(self,sock):
        super().__init__(sock)
        self.samples = []

    def query(self,lo,hi):
        req = request(0,lo,hi)
        start = now()
        self.sock.sendall(req)
        seq,header = struct.unpack(">Q19s",self.stream.read(27))
        accept,end,fetch,body,count,payloads,poll = TRACE.unpack(self.stream.read(TRACE.size))
        size = struct.unpack(">I",self.stream.read(4))[0]
        data = self.stream.read(size+2)
        stop = now()
        parts = [accept-start,fetch-body,body,end-accept-fetch,stop-end]
        require(min(parts)>=0 and sum(parts)==stop-start and len(data)==size+2,parts)
        require(poll<=accept,"poll timestamp")
        self.samples.append([stop-start,*parts,count-payloads,payloads,max(0,poll-start)])
        return stop-start,header+data,seq


class Profile(Shared):
    reader_class = Timed


def run(n,exe,concurrent,warm):
    samples = []
    with TemporaryDirectory() as tmp:
        nx = Native(Path(tmp))
        load_native(nx,n)
        for epoch in range(2):
            c = Profile(nx.root,exe)
            try:
                if warm:
                    c.readers[0].query(1,2147483647)
                    c.readers[0].samples.clear()
                if concurrent:
                    workload(c,epoch*2100)
                    samples.extend(s for r in c.readers for s in r.samples[300:])
                else:
                    start = epoch*2*(50+12*159)
                    block(c,n,start,50)
                    for b in range(12):
                        for r in c.readers:
                            r.samples.clear()
                        times,_ = block(c,n,start+100+b*318,159)
                        ordered = [s for pair in zip(*(r.samples for r in c.readers),strict=True) for s in pair]
                        require([s[0] for s in ordered]==[x[3] for x in times]+[x[5] for x in times],"trace")
                        samples.extend(ordered[:159])
                c.sock.shutdown(1)
                require(c.p.wait(timeout=60)==0,"close")
            finally:
                c.kill()
    return samples


def report(name,kind,n,values):
    ordered = sorted(values)
    rank = ceil(.99*len(ordered))
    for label,items in (("all",ordered),("p99",ordered[rank-1:rank]),("tail",ordered[rank:])):
        yield dict(arm=name,workload=kind,rows=n,subset=label,count=len(items),
                   **{k:median(x[i] for x in items)/(1000 if i<6 else 1) for i,k in enumerate(
                       ("elapsed_us","accept_us","index_us","body_us","compute_us","reply_us","index_calls","body_calls"))},
                   accept_majority=sum(x[1]*2>x[0] for x in items),
                   before_poll_us=median(x[8] for x in items)/1000,
                   before_poll_majority=sum(x[8]*2>x[0] for x in items),
                   fetch_majority=sum((x[2]+x[3])*2>x[0] for x in items))


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--improved",action="store_true")
    p.add_argument("--warm",action="store_true")
    a = p.parse_args()
    name = "improved" if a.improved else "before"
    if a.warm:
        name += "-warm"
    OUT.mkdir(parents=True,exist_ok=True)
    def configure(root,edit):
        peers(root,edit)
        if a.improved:
            from research.cache.article_read import optimize
            optimize(root,edit,eager=True)
            edit("src/engine/wal/tree-wal.h","#include <pthread.h>","#define NX_QUERY_TRACE\n#include <pthread.h>")
        instrument(root,edit)
    exe = OUT/("trace-"+name)
    build_session(ROOT,exe,configure)
    rows = []
    for n,kind in ((100000,"concurrent"),(100000,"range"),(10000000,"range")):
        samples = run(n,exe,kind=="concurrent",a.warm)
        (OUT/f"{name}-{n}-{kind}.json").write_text(json.dumps(samples))
        rows.extend(report(name,kind,n,samples))
        write(OUT/f"{name}.csv",rows)
        print(rows[-2:],flush=True)
