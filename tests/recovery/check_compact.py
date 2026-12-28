"""Exercise NWR4 delta replay, point ordering, repack cutover and conflict checks."""
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import zlib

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


def mixed_ranges(exe,d):
    # The point queue accepts up to 4096 bytes. Larger values use the
    # same split-record output path as ranges crossing leaf boundaries.
    block = bytes(range(256))
    last = b"\xff"*256
    rows = [(key(i),bytes([i])) for i in range(129)]
    rows[0] = (key(0),b"")
    rows[1] = (key(1),block*16)
    rows[2] = (key(2),block*16+b"!")
    rows.append((last,block*256))
    sp.run([exe,"load-reuse"],cwd=d,input=pack(rows),capture_output=True,check=True)
    batch = d/"batch"
    miss = (key(129),key(230))
    requests = [(key(1),key(1)), (key(0),key(0)), miss, (key(2),key(2)),
                (key(128),key(128)), (key(0),last), (last,last), (key(0),key(0))]
    expected = [row for lo,hi in requests for row in rows if lo<=row[0]<=hi]
    with client(d,d/"result","wal-compact",exe) as c:
        batch.write_bytes(pack(requests))
        info = c.select(pack(expected))
        check(info["levels"]>1 and info["parallel"]==4 and info["rows"]==len(expected),info)
        batch.write_bytes(pack([miss]))
        c.select(pack([]))

    # Damage only the checksum of the maximum-size value. A failed
    # stream may contain a valid prefix, but never that row or a trailer.
    tree, = d.glob("nodes.*")
    data = tree.read_bytes()
    value = rows[-1][1]
    crc = data.index(value)+len(value)
    check(data[crc:crc+4]==zlib.crc32(value).to_bytes(4,"big"),"maximum value checksum")
    with tree.open("r+b") as f:
        f.seek(crc)
        f.write(bytes([data[crc] ^ 1]))
    batch.write_bytes(pack(requests))
    bad = sp.run([exe,"wal-compact"],cwd=d,input=bytes([4]),capture_output=True,timeout=10)
    prefix = pack(expected[:expected.index(rows[-1])])[:-2]
    check(bad.returncode==2 and prefix.startswith(bad.stdout),"bad range checksum or partial COPY")
    large_leaf_ranges(exe,d/"large-leaf")
    print(exe.parent.name,"mixed points, multi-leaf ranges, empty and maximum COPY records, CRC OK")


def large_leaf_ranges(exe,d):
    # Each COPY tuple has an 8-byte key and 10 bytes of framing.
    # Pairs 1..2 and 2..3 occupy exactly 128 KiB and one byte more.
    d.mkdir()
    sizes = (2,65518,65518,65519,65536,65535,65534,2)
    rows = [(key(i),bytes([i])+b"x"*(n-1)) for i,n in enumerate(sizes)]
    check(len(pack(rows[1:3]))-len(pack([]))==128*1024,"exact fill")
    check(len(pack(rows[2:4]))-len(pack([]))==128*1024+1,"one byte over")
    sp.run([exe,"load-reuse"],cwd=d,input=pack(rows),capture_output=True,check=True)
    batch = d/"batch"
    # A queued point on either side of a range and an oversized point
    # must all appear in request order, with a single COPY trailer.
    requests = [(key(7),key(7)),(key(1),key(2)),(key(0),key(0)),(key(2),key(3)),
                (key(4),key(4)),(key(1),key(5)),(key(7),key(7))]
    expected = [row for lo,hi in requests for row in rows if lo<=row[0]<=hi]
    with client(d,d/"result","wal-compact",exe) as c:
        batch.write_bytes(pack([(key(1),key(7))]))
        info = c.select(pack(rows[1:]))
        check(info["levels"]==1 and info["rows"]==7,info)
        batch.write_bytes(pack(requests))
        info = c.select(pack(expected))
        check(info["parallel"]==3 and info["rows"]==len(expected),info)

    # Key 6 is just beyond the upper bound of the final range. A new
    # reader must still return that whole range and the point at key 7.
    tree, = d.glob("nodes.*")
    data = tree.read_bytes()
    value = rows[6][1]
    crc = data.index(value)+len(value)
    check(data[crc:crc+4]==zlib.crc32(value).to_bytes(4,"big"),"key 6 checksum")
    with tree.open("r+b") as f:
        f.seek(crc)
        f.write(bytes([data[crc] ^ 1]))
    with client(d,d/"result","wal-compact",exe) as c:
        batch.write_bytes(pack(requests))
        c.select(pack(expected))

    # Force output past the 1 MiB stdout buffer before reaching the
    # damaged value. Keys 3 and 4 each overflow with the next tuple.
    # Key 5 is still pending when key 6 fails verification.
    batch.write_bytes(pack(requests*2+[(key(3),key(7))]))
    prefix = pack(expected*2+rows[3:5])[:-2]
    bad = sp.run([exe,"wal-compact"],cwd=d,input=bytes([4]),capture_output=True,timeout=10)
    check(bad.returncode==2 and bad.stdout.startswith(pack(expected)[:-2])
          and prefix.startswith(bad.stdout),"bad same-leaf COPY prefix or CRC accepted")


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
                mixed_ranges(ROOT/"out"/profile/"kv-bulk",Path(tmp))
            with TemporaryDirectory() as tmp:
                suite(ROOT/"out"/profile/"kv-bulk",Path(tmp))
            with TemporaryDirectory() as tmp:
                recycle_all(ROOT/"out"/profile/"kv-bulk",Path(tmp))
