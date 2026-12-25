"""Native multilevel tree side of managed_probe.py."""
import os
from pathlib import Path
import struct
import subprocess as sp
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from tools.build.build import build, ROOT
from benchmarks.workloads.compare import EXE
from benchmarks.workloads.compare_edits import base, native, wire
from benchmarks.workloads.compare_tree_wal import client, check, verify_stream

PRIOR = "741daad18c425cea2a6354aea5da5d7e5d07e01a"
OLD_EXE = ROOT/"out/741daad-kv-bulk"


def baseline(sdk,revision=PRIOR,destination=OLD_EXE):
    with TemporaryDirectory() as temp:
        root = Path(temp)
        files = sp.check_output(["git","ls-tree","-r","--name-only",revision,"bulk"],
                               cwd=ROOT,text=True).splitlines()
        for name in files:
            if name.endswith((".nx",".toml",".h",".c")):
                dst = root/Path(name).relative_to("bulk")
                dst.parent.mkdir(parents=True,exist_ok=True)
                dst.write_bytes(sp.check_output(["git","show",revision+":"+name],cwd=ROOT))
        build(sdk,project=root,source=root)
        destination.parent.mkdir(exist_ok=True)
        (root/"out/release/kv-bulk").replace(destination)


def native_trial(n,run,engine,workload,*,service=None,binary=None,repack=None,observe=None,reserve_mib=0,sync_policy=0):
    old = engine=="prior"
    command = service or ("wal" if old else "wal-reuse")
    exe = binary or (OLD_EXE if old else EXE)
    env = {k:v for k,v in os.environ.items() if not k.startswith(("NX_WAL_","NX_INDEX_"))}
    env["NX_WAL_SYNC_POLICY"] = str(sync_policy)
    if reserve_mib:
        env["NX_WAL_RESERVE_MIB"] = str(reserve_mib)
    if engine=="serial":
        env["NX_WAL_SERIAL"] = "1"
    if engine in ("unpaced","whole"):
        env["NX_WAL_MIB_S"] = "0"
    if engine=="whole":
        env["NX_WAL_CHUNK_KIB"] = "131072"
    if engine=="uncached":
        env["NX_INDEX_MIB"] = "0"
    with TemporaryDirectory() as tmp:
        d = Path(tmp)
        src,batch,result = d/"base",d/"batch",d/"stream"
        base(src,n)
        load = native(d,"load-split" if old else "load-reuse",src,result)
        with client(d,result,command,exe,env) as c:
            def verify(keys,want):
                batch.write_bytes(wire((k,struct.pack(">Q",k)) for k in sorted(keys)))
                return c.select(wire(want))
            if observe:
                observe.start(d)
            t = perf_counter_ns()
            records,edits = workload(n,run,batch,lambda j,op:c.request(j+6),
                                     None if engine in ("burst","serial","baseline-burst","elastic") else verify)
            wall = perf_counter_ns()-t
            cp = c.request(9)
            complete = perf_counter_ns()-t
            if observe:
                observe.stop()
        with client(d,result,command,exe,env) as clean:
            check(clean.initial["replayed"]==0,clean.initial)
            scan = clean.request(3)
        check(scan["rows"]==n,scan)
        verify_stream(src,result,edits)
        tree, = d.glob("nodes.*")
        head = (d/"tree.nxb").read_bytes()
        final = tree.stat().st_size+len(head)
        check(not any(f.stat().st_size for f in (d/"wal.d").iterdir()),"log not drained")
        if not old:
            check(head[:4]==b"NXH3" and int.from_bytes(head[84:92],"big")==len(records),head[:4])
            free = sum(int.from_bytes(head[i:i+8],"big") for i in range(100,len(head),16))
            check(free==cp["free"],"free bytes")
        vacuum = None
        if repack:
            vacuum = repack(d,exe)
            check(vacuum["before"]==final and vacuum["after"]<final,vacuum)
            with client(d,result,command,exe,env) as packed:
                check(packed.initial["seq"]==len(records) and not packed.initial["replayed"],"sequence")
                check(packed.request(3)["rows"]==n,"packed count")
            verify_stream(src,result,edits)
        return dict(repack=vacuum,initial=load["bytes"],final=final,settings=c.initial,load=load,
                    samples=records,cuts=c.jobs,wall_ns=wall,complete_ns=complete,
                    checkpoint=cp,clean=clean.initial,scan=scan,head=len(head),
                    prior=PRIOR if old else None)


if __name__=="__main__":
    import sys
    baseline(Path(sys.argv[1]).resolve())
