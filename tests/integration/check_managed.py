"""Exercise reuse and cache invalidation in one live session, then after replay."""
import fcntl
import os
from pathlib import Path
import random
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.build import ROOT
from benchmarks.workloads.compare_tree_wal import client, check
from tests.integration.check_bulk import pack
from tests.regression.check_reuse import audit, key


def test(exe,d,command):
    model = {key(i):i.to_bytes(4,"big") for i in range(24000)}
    batch,result = d/"batch",d/"result"
    sp.run([exe,"load-reuse"],cwd=d,input=pack(sorted(model.items())),stderr=sp.PIPE,check=True)
    nodes, = d.glob("nodes.*")
    with nodes.open("rb") as reader:
        fcntl.flock(reader,fcntl.LOCK_SH)
        check(sp.run([exe,command],cwd=d,input=b"").returncode==9,"pinned root")
    env = dict(os.environ,NX_INDEX_MIB="1",NX_WAL_CHUNK_KIB="4",NX_WAL_MIB_S="128")
    rng = random.Random(29401)
    def select(c,lo,hi):
        batch.write_bytes(pack([(key(lo),key(hi))]))
        return c.select(pack((key(i),model[key(i)]) for i in range(lo,hi+1) if key(i) in model))
    with client(d,result,command,exe,env) as c:
        check(0<c.initial["cache_bytes"]<=1024**2,"bound")
        check(select(c,0,23999)["evictions"]>0,"did not exercise LRU")
        select(c,500,540)
        check(select(c,500,540)["hits"]>0,"repeat hit")
        reused = 0
        for turn in range(36):
            ids = [507, 508,*rng.sample(range(1000,23000),5)]
            op = (7,8,6)[turn%3]
            if op!=7:
                ids = ids[:2]
            rows = [(key(i),b"" if op==8 else rng.randbytes(rng.choice([0,12,513,8192]))) for i in ids]
            batch.write_bytes(pack(rows))
            m = c.request(op)
            if op==8:
                for k,_ in rows:
                    del model[k]
            else:
                model.update(rows)
            check(m["seq"]==turn+1 and m["rows"]==len(model),m)
            check(m["growth"]+m["reused"]==m["staged"],m)
            reused += m["reused"]
            select(c,490,550)
            if turn%4==3 and turn<32:
                cp = c.request(9)
                check(audit(d,model)==cp["free"],"free inventory")
        check(reused>0,"no reuse")
        check(any(r["sleep_ns"] for r in c.jobs),"pacing")
        check(all(r["largest"]<=4096 for r in c.jobs),"write bound")
    with client(d,result,command,exe,dict(env,NX_INDEX_MIB="0")) as c:
        check(c.initial["replayed"]==4 and c.initial["cache_bytes"]==0,c.initial)
        a = select(c,0,23999)
        check(a["hits"]==0 and a["bypass"]>0,"cache disabled")
        cp = c.request(9)
        check(audit(d,model)==cp["free"],"replayed inventory")
    head = d/"tree.nxb"
    saved = head.read_bytes()
    for at in (32,84,92,len(saved)-1):
        bad = bytearray(saved)
        bad[at] ^= 1
        head.write_bytes(bad)
        check(sp.run([exe,command],cwd=d,input=b"").returncode==2,at)
    head.write_bytes(saved)
    with client(d,result,command,exe,env) as c:
        check(c.initial["replayed"]==0 and c.initial["seq"]==36,c.initial)
        c.request(3)
    check(result.read_bytes()==pack(sorted(model.items())),"scan")
    print(exe.parent.name,"managed cache, bounds, pinning, pacing, CRC, 36 edits, 9 audits, replay OK")


def grouped(exe,d,command):
    # The largest supported keys give a four-level tree without a large
    # value file. Exercise the 64 KiB branch allocator and its free tails.
    def name(i):
        return key(i).ljust(256,b"x")
    model = {name(i):b"" for i in range(175000)}
    batch,result = d/"batch",d/"result"
    sp.run([exe,"load-reuse"],cwd=d,input=pack(model.items()),stderr=sp.PIPE,check=True)
    with client(d,result,command,exe) as c:
        for turn in range(4):
            edits = [(name(i),bytes([turn])*20) for i in range(1,175000,631)]
            batch.write_bytes(pack(edits))
            m = c.request(7)
            model.update(edits)
            check(m["levels"]==4 and m["slack"]>0,m)
            if turn==3:
                check(m["reused"]>0,m)
            else:
                cp = c.request(9)
                check(audit(d,model)==cp["free"],"group inventory")
    # Page-cache and writeback settings may change between commit and redo.
    env = dict(os.environ,NX_WAL_MIB_S="0",NX_INDEX_MIB="0",NX_WAL_CHUNK_KIB="32")
    with client(d,result,command,exe,env) as c:
        check(c.initial["replayed"]==1,c.initial)
        cp = c.request(9)
        check(audit(d,model)==cp["free"],"group replay")
        check(not c.jobs[-1]["sleep_ns"] and c.jobs[-1]["largest"]<=32768,c.jobs)
    print(exe.parent.name,"4 levels, grouped allocation, 4 audits and replay OK")


if __name__=="__main__":
    for profile in ("debug","release"):
        for command in ("wal-reuse","wal-compact"):
            with TemporaryDirectory() as tmp:
                test(ROOT/"out"/profile/"kv-bulk",Path(tmp),command)
            with TemporaryDirectory() as tmp:
                grouped(ROOT/"out"/profile/"kv-bulk",Path(tmp),command)
