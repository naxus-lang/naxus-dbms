"""Matched NXA fsync diagnostics. All instrumentation lives in temporary builds."""
import argparse
import fcntl
import json
import os
from pathlib import Path
from random import Random
import shutil
import struct
from tempfile import TemporaryDirectory
from threading import Event, Thread
from functools import partial
from time import perf_counter_ns as now

from benchmarks.workloads.article_index_bench import ROOT, Session, build_session, measure, require, Native, load_native
from research.experiments.article_session import full_rebuild
from benchmarks.workloads.article_soak import operation, row, block, pack

OUT = ROOT/"out/article-sync"
# WAL append, data, manifest, directory, WAL reset. Each row also contains
# wall, thread CPU, gate, pwrite bytes/calls and CRC of ranges and payloads.
FRAME = struct.Struct("=32Q")


def trace(root, edit):
    edit("src/engine/transaction/sync-order.h","static int syncfd(int fd) {",'''static U trace_on, sync_count, diag[32];
static int syncfd(int fd) {''')
    edit("src/engine/transaction/sync-order.h","    int r;",'''    U cpu = clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID);
    int r;''')
    edit("src/engine/transaction/sync-order.h","    gate_ns = enter-start;",'''    gate_ns = enter-start;
    if (trace_on) {
        if (sync_count>=5 || ((fd==store)!=(sync_count==1)) || ((fd==dir)!=(sync_count==3))) exit(2);
        U *slot=diag+6*sync_count++;
        slot[0]=syscall_ns;
        slot[1]=clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID)-cpu;
        slot[2]=gate_ns;
    }''')
    edit("src/engine/wal/tree-wal.h","        p += k;\n        n -= k;\n        at += k;\n    }\n    return calls;",
         '''        if (trace_on) {
            if (sync_count>2 || ((fd==store)!=(sync_count==1))) exit(2);
            U *slot=diag+6*sync_count;
            U range[2]={at,(U)k};
            slot[3]+=k;
            ++slot[4];
            slot[5]=crc32(crc32(slot[5],(const unsigned char *)range,sizeof range),p,(uInt)k);
        }
        p += k;
        n -= k;
        at += k;
    }
    return calls;''')
    group="src/engine/transaction/group.h"
    edit(group,"transaction_start = wal_clock();",'''memset(diag,0,sizeof diag);
    trace_on=1; sync_count=0;
    transaction_start = wal_clock();''')
    edit(group,"unsigned char ack[8];",'''trace_on=0;
        if (sync_count!=5 || !diag[3] || !diag[9] || !diag[15]) exit(2);
        diag[30]=atomic_load(&collisions);
        diag[31]=times.fetch;
        unsigned char ack[8];''')
    edit(group,"fwrite(ack,1,8,stdout)!=8 || fflush(stdout)",
         "fwrite(ack,1,8,stdout)!=8 || fwrite(diag,sizeof diag,1,stdout)!=1 || fflush(stdout)")


class Traced(Session):
    def apply(self,*ops):
        elapsed=super().apply(*ops)
        t=FRAME.unpack(self.read(FRAME.size))
        require(not t[30] and sum(t[:30:6])<=elapsed,"overlap")
        return (elapsed,*t)


def copy_files(src, dst):
    # Independent allocations, no hard links or copy-on-write clones.
    with src.open("rb") as a, open(dst,"xb") as b:
        shutil.copyfileobj(a,b,1024*1024)
        b.flush()
        os.fsync(b.fileno())


def audit(root, n, end):
    model={}
    for j in range(end):
        (a,u,d),_=operation(j,n)
        model[a[0]],model[u[0]],model[d]=row(*a),row(*u),None
    keys=sorted(model)
    q=pack((struct.pack(">I",i),)*2 for i in keys)
    v,data,_=Native(root).view(b"\x04"+block(q))
    require(v[1]==3*end and data==pack(model[k] for k in keys if model[k]),"restart audit")


def sentinel(f,j):
    # Independent same-volume file. Not part of either measured transaction.
    os.pwrite(f.fileno(),struct.pack("=Q",j)*512,(j%256)*4096)
    t=now()
    os.fsync(f.fileno())
    return now()-t


def reader(fd, stop, counts):
    rng=Random(295)
    while not stop.is_set():
        require(len(os.pread(fd,16384,rng.randrange(8192)*16384))==16384,"read probe")
        counts[0]+=1
        stop.wait(.001)


def writer(fd,stop,counts,large=False):
    # External I/O control, isolated scratch file, at most 32 MiB per block.
    payload=os.urandom(8388608 if large else 524288)
    while not stop.is_set() and counts[0]<(4 if large else 32):
        require(os.pwrite(fd,payload,counts[0]*len(payload))==len(payload),"write probe")
        os.fsync(fd)
        counts[0]+=1
        stop.wait(.035 if large else .010)


def run(n, rounds, perturb, peer=None):
    with TemporaryDirectory() as tmp:
        base=Path(tmp)
        roots=[base/"left",base/"right"]
        roots[0].mkdir()
        load_native(Native(roots[0]),n)
        shutil.copytree(*roots,copy_function=lambda a,b:copy_files(Path(a),b))
        print(n,"same initial bytes",flush=True)
        with (base/"sentinel").open("w+b") as f, (base/"reader").open("w+b") as g:
            if perturb==1:
                for _ in range(128):
                    g.write(os.urandom(1024*1024))
                g.flush()
                os.fsync(g.fileno())
                fcntl.fcntl(g.fileno(),fcntl.F_NOCACHE,1)
            for j in range(256):
                sentinel(f,j)
            samples=[]
            for epoch,swap in enumerate((0,1,1,0)):
                db=[]
                if peer:
                    peer.before(epoch)
                answers=[]
                try:
                    for k,tag in enumerate(("rebuild","delta")):
                        db.append(Traced(roots[k^swap],OUT/tag))
                    require(db[0].version==db[1].version,"generation")
                    for step in range(0,rounds,100):
                        start=epoch*rounds+step
                        stress=bool(perturb) and (step//100+epoch)%4 in (1,2)
                        stop,counts=Event(),[0]
                        job=partial(writer,large=perturb>=3) if perturb>=2 else reader
                        errors=[]
                        def worker_job():
                            try:
                                job(g.fileno(),stop,counts)
                            except Exception as exc:
                                errors.append(exc)
                        worker=Thread(target=worker_job)
                        if stress:
                            worker.start()
                            if perturb==4:
                                worker.join()
                        try:
                            for j in range(start,start+100):
                                # ABBA, then BAAB. Both versions run each logical request.
                                lead=int(j%4 in (1,2))^(epoch%2)
                                pair=[None,None]
                                probe=sentinel(f,j) if j%5==0 else None
                                for k in (lead,1-lead):
                                    result,reply=measure(db[k],n,j,1,0)
                                    pair[k]=result[0]
                                    if k==lead:
                                        expected=reply
                                    else:
                                        require(expected==reply,("query",j))
                                answers.extend(expected)
                                for i in range(3):
                                    # Compare every call count, length and offset/content CRC.
                                    require(all(pair[0][i][a:a+3]==pair[1][i][a:a+3]
                                                for a in (4,10,16)),("write trace",j,i))
                                samples.append((j,epoch,swap,lead,int(stress),probe,pair))
                        finally:
                            stop.set()
                            if stress:
                                worker.join()
                                if errors:
                                    raise errors[0]
                                require(counts[0]>0,"missing I/O control")
                        if stress:
                            print("writes" if perturb>=2 else "reads",start,counts[0],flush=True)
                finally:
                    for c in db:
                        c.kill()
                if peer:
                    peer.after(epoch,answers,roots)
                print(n,epoch,"paired trace OK",flush=True)
        for root in roots:
            audit(root,n,4*rounds)
        print(n,"restart audits OK",flush=True)
        return samples


def build_pair(previous):
    OUT.mkdir(exist_ok=True,parents=True)
    def control(root,edit):
        if not previous:
            full_rebuild(root,edit)
        trace(root,edit)
    build_session(previous.resolve() if previous else ROOT,OUT/"rebuild",control)
    build_session(ROOT,OUT/"delta",trace)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--previous",type=Path)
    p.add_argument("--sizes",nargs="+",type=int,choices=(100000,1000000,10000000),default=[1000000,10000000])
    p.add_argument("--rounds",type=int,default=2500)
    load=p.add_mutually_exclusive_group()
    load.add_argument("--reads",action="store_true")
    load.add_argument("--writes",action="store_true")
    load.add_argument("--bursts",action="store_true")
    load.add_argument("--serial",action="store_true")
    a=p.parse_args()
    require(a.rounds>=200 and a.rounds%100==0,"blocks of 100")
    require(not any(key.startswith(("NX_WAL_","NX_INDEX_","NX_BULK_")) for key in os.environ),"non-default tuning")
    build_pair(a.previous)
    control_io=4 if a.serial else 3 if a.bursts else 2 if a.writes else int(a.reads)
    for n in a.sizes:
        samples=run(n,a.rounds,control_io)
        (OUT/f"{n}-{a.rounds}-{control_io}.json").write_text(json.dumps(samples))
