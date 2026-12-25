"""Exercise NWR4 delta replay, point ordering, repack cutover and conflict checks."""
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.build import ROOT
from tests.integration.check_bulk import pack
from tests.regression.check_reuse import audit, key
from research.storage.compact_tree import repack
from benchmarks.workloads.compare_tree_wal import client, check


def suite(exe,d):
    command = "wal-compact"
    model = {key(i):key(i)*64 for i in range(8000)}
    batch,result = d/"batch",d/"result"
    sp.run([exe,"load-reuse"],cwd=d,input=pack(model.items()),capture_output=True,check=True)
    keys = list(range(0,8000,40))
    def edit(c,k):
        rows = [(key(i),bytes([k])*512) for i in keys]
        batch.write_bytes(pack(rows))
        m = c.request(7)
        model.update(rows)
        return m
    def points(c):
        ids = keys[::-1]+keys+[9000,42,42,0]
        batch.write_bytes(pack((key(i),key(i)) for i in ids))
        return c.select(pack((key(i),model[key(i)]) for i in ids if key(i) in model))
    with client(d,result,command,exe) as c:
        check(points(c)["parallel"]==len(keys)*2+3,"ordered points")
        # A real range after queued point values must flush them first.
        batch.write_bytes(pack([(key(41),key(41)),(key(0),key(3))]))
        c.select(pack((key(i),model[key(i)]) for i in [41,0,1,2,3]))
        for i in range(10):
            m = edit(c,i)
            check(i<2 or m["folded"]>0,m)
            check(points(c)["parallel"]==0,"unpublished values")
    # The old replay algorithm cannot consume an NWR4 segment.
    check(sp.run([exe,"wal-reuse"],cwd=d,input=b"",capture_output=True).returncode==2,"dialect")
    with client(d,result,command,exe) as c:
        check(c.initial["replayed"]==10,c.initial)
        points(c)
        m = c.request(9)
        check(audit(d,model)==m["free"],m)
    def race(step):
        if step=="built":
            with client(d,result,command,exe) as c:
                edit(c,10)
    try:
        repack(d,exe,race)
    except ValueError as e:
        check(str(e)=="pending WAL",e)
    else:
        raise ValueError("lost concurrent transaction")
    with client(d,result,command,exe) as c:
        check(c.initial["seq"]==11,c.initial)
        points(c)
    for step in ("linked","renamed","durable"):
        p = sp.run([sys.executable,"-B","-m",__spec__.name,"kill",exe,d,step],timeout=30)
        check(p.returncode==-signal.SIGKILL,(step,p.returncode))
        with client(d,result,command,exe) as c:
            check(c.initial["seq"]==11,c.initial)
            points(c)
            audit(d,model)
    with client(d,result,command,exe) as c:
        edit(c,11)
    r = repack(d,exe)
    check(r["after"]<r["before"] and audit(d,model)==0,r)
    with client(d,result,command,exe) as c:
        check(c.initial["seq"]==12,c.initial)
        points(c)
        edit(c,12)
        c.request(9)
        audit(d,model)
    print(exe.parent.name,"folds, replay, points, stale repack, 3 kills and re-edit OK")


def recycle_all(exe,d):
    # A 252-byte value plus checksum fits exactly one slot. From the third
    # edit on both the value and the single leaf can be entirely reused.
    batch,result = d/"batch",d/"result"
    sp.run([exe,"load-reuse"],input=pack([(key(1),bytes(252))]),cwd=d,
           capture_output=True,check=True)
    with client(d,result,"wal-compact",exe) as c:
        for i in range(1,7):
            batch.write_bytes(pack([(key(1),bytes([i])*252)]))
            m = c.request(7)
            if i>2:
                check(m["folded"]>0 and m["staged"]==0 and m["wal_bytes"]>0,m)
    with client(d,result,"wal-compact",exe) as c:
        check(c.initial["replayed"]==6,c.initial)
        c.request(9)
    check(audit(d,{key(1):bytes([6])*252})>0,"slot reuse")
    # Locate the sole value through the published leaf and corrupt it.
    head = (d/"tree.nxb").read_bytes()
    leaf = int.from_bytes(head[48:56],"big")
    tree, = d.glob("nodes.*")
    with tree.open("r+b") as f:
        f.seek(leaf+16+2+4+8+4)
        pos = int.from_bytes(f.read(8),"big")
        f.seek(pos)
        check(f.read(1)==b"\x06","value reference")
        f.seek(pos)
        f.write(b"\x07")
    batch.write_bytes(pack([(key(1),key(1))]*128))
    bad = sp.run([exe,"wal-compact"],cwd=d,input=bytes([4]),capture_output=True,timeout=10)
    check(bad.returncode==2,"bad point checksum accepted")
    print(exe.parent.name,"zero-growth edits, replay and parallel value CRC OK")


if __name__=="__main__":
    if len(sys.argv)>1:
        def stop(step):
            if step==sys.argv[4]:
                os.kill(os.getpid(),signal.SIGKILL)
        repack(Path(sys.argv[3]),Path(sys.argv[2]),stop)
    else:
        for profile in ("debug","release"):
            with TemporaryDirectory() as tmp:
                suite(ROOT/"out"/profile/"kv-bulk",Path(tmp))
            with TemporaryDirectory() as tmp:
                recycle_all(ROOT/"out"/profile/"kv-bulk",Path(tmp))
