"""Separate phase instrumentation, excluded from the PostgreSQL timing trial."""
from contextlib import ExitStack
from pathlib import Path
import shutil
from statistics import median
import struct
from tempfile import TemporaryDirectory

from research.experiments.article_commit_probe import (ARMS, OPS, ROOT, OUT, SINGLE, INLINE, Native, Session,
                                  build_session, copy_files, load_native, measure, require,
                                  variant, write)
from research.experiments.article_sync_probe import audit, trace

FRAME = struct.Struct("=41Q")
MASKS = (0,INLINE,SINGLE|INLINE,7)


def instrument(root, edit, mask):
    variant(edit,mask)
    trace(root,edit)
    # For WAL compare the same concatenated byte stream across 1 and 2 writes.
    # Data and manifest retain the original position/length/content fingerprint.
    edit("src/engine/wal/tree-wal.h","slot[5]=crc32(crc32(slot[5],",
         "slot[5]=!sync_count ? crc32(slot[5],p,(uInt)k) : crc32(crc32(slot[5],")
    edit("src/engine/transaction/sync-order.h","sync_count, diag[32]","sync_count, diag[41]")
    group = "src/engine/transaction/group.h"
    stamps = [(group,"log_edit(group_crc);"),("src/engine/wal/tree-wal.h","Generation *g = arg;"),
              ("src/platform/common/io.c","pack(b+28,4,crc32(0,b,28));"),("src/platform/common/io.c","pending = 1;"),
              ("src/platform/common/io.c",'boundary("ready");'),("src/platform/common/io.c","new_nodes = pending = 0;")]
    for i,(path,marker) in enumerate(stamps,32):
        edit(path,marker,marker+f"\n    if (trace_on) diag[{i}] = sync_clock();")
    edit("src/engine/wal/tree-wal.h","atomic_store(&worker_done,1);",
         "if (trace_on) diag[38] = sync_clock();\n    atomic_store(&worker_done,1);")
    marker = "run_checkpoint(1);" if mask&INLINE else "join_cut();"
    edit(group,marker,marker+"\n        diag[39]=sync_clock(); diag[40]=times.append;")


class Timed(Session):
    def apply(self,*ops):
        elapsed = super().apply(*ops)
        t = FRAME.unpack(self.read(FRAME.size))
        clocks = t[32:40]
        syncs = t[:30:6]
        require(not t[30] and list(clocks)==sorted(clocks),"sync overlap or clock order")
        require(t[39]-t[32]+t[0]<=elapsed,"invalid checkpoint clock")
        # trace() also checks count, store, directory and writes at each step.
        require(t[4]==(1 if self.mask&SINGLE else 2),"unexpected WAL call count")
        signature = (t[3],t[5],*t[9:12],*t[15:18])
        return signature, dict(wal_write=t[40],wal_sync=t[0],data_sync=t[6],head_sync=t[12],
                 dir_sync=t[18],reset_sync=t[24],sync_total=sum(syncs),
                 create=t[35]-t[34],rename=t[37]-t[36],
                 cut_edges=t[33]-t[32]+t[39]-t[38],after_wal=t[39]-t[32],
                 sync_create_rename=sum(syncs)+t[35]-t[34]+t[37]-t[36],reply=elapsed)


def main():
    OUT.mkdir(parents=True,exist_ok=True)
    n, rounds = 100000, 2000
    for mask in MASKS:
        build_session(ROOT,OUT/("trace-"+ARMS[mask]),lambda root,edit: instrument(root,edit,mask))
    with TemporaryDirectory() as tmp:
        seed = Path(tmp)/"seed"
        seed.mkdir()
        load_native(Native(seed),n)
        samples = {(m,i):[] for m in MASKS for i in range(3)}
        with ExitStack() as stack:
            conns = {}
            for m in MASKS:
                dest = Path(tmp)/ARMS[m]
                shutil.copytree(seed,dest,copy_function=lambda src,dst:copy_files(Path(src),dst))
                c = Timed(dest,OUT/("trace-"+ARMS[m]))
                stack.callback(c.kill)
                c.mask = m
                conns[m] = c
            for j in range(rounds+100):
                k = j%4
                order = MASKS if j//4%2==0 else MASKS[::-1]
                want = None
                for m in order[k:]+order[:k]:
                    result, reply = measure(conns[m],n,j,1,0)
                    actual = (reply,[sig for sig,_ in result[0][:3]])
                    if want is None:
                        want = actual
                    require(want==actual,(j,m,"query or write mismatch"))
                    if j>=100:
                        for i,(_,values) in enumerate(result[0][:3]):
                            samples[m,i].append(values)
        for m in MASKS:
            audit(Path(tmp)/ARMS[m],n,rounds+100)
    rows = []
    for (m,i),data in samples.items():
        rows.append(dict(rows=n,arm=ARMS[m],op=OPS[i],samples=len(data),
                         **{key+"_us":median(x[key] for x in data)/1000 for key in data[0]}))
    write(OUT/"phases.csv",rows)
    print("phase timings, 5 syncs, write signatures, queries and restart OK")


if __name__=="__main__":
    main()
