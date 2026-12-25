"""Isolate file-cache order from engine-cache effects using fresh APFS clones."""
import argparse
import ctypes as c
import json
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from benchmarks.workloads.compare import EXE, SIZES
from benchmarks.workloads.compare_edits import ROOT, base, native
from benchmarks.workloads.compare_tree_wal import client, check
from benchmarks.workloads.managed_reads import queries

ENGINES = ("legacy","inline","compact","uncached")


def isolate(root,n):
    src,result = root/"base",root/"out"
    base(src,n)
    native(root,"load-reuse",src,result)
    tree, = root.glob("nodes.*")
    records = []
    lib = c.CDLL(None,use_errno=True)
    for run in (1,2):
        for engine in ENGINES[::1 if run==1 else -1]:
            with TemporaryDirectory(dir=root) as td:
                d = Path(td)
                if lib.clonefile(os.fsencode(tree),os.fsencode(d/tree.name),0):
                    raise OSError(c.get_errno(),"clonefile")
                shutil.copyfile(root/"tree.nxb",d/"tree.nxb")
                command = "wal-reuse" if engine=="legacy" else "wal-compact"
                env = dict(os.environ,NX_INDEX_MIB="0" if engine=="uncached" else "64",
                           NX_POINT_PARALLEL="0" if engine=="inline" else "1")
                for phase in ("clone","reread"):
                    # Restart the engine to empty its own cache in both phases.
                    with client(d,result,command,EXE,env) as db:
                        for seq,(data,want) in enumerate(queries(n,run,"changing"),1):
                            (d/"batch").write_bytes(data)
                            m = db.select(want)
                            check(m["io_ok"] and m["rows"]==1000,m)
                            records.append(dict(m,engine=engine,phase=phase,run=run,seq=seq))
                    print(n,run,engine,phase,flush=True)
    return records


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=ROOT/"out/compact")
    args = p.parse_args()
    args.root.mkdir(parents=True,exist_ok=True)
    n = max(SIZES)
    with TemporaryDirectory() as tmp:
        data = isolate(Path(tmp),n)
        (args.root/f"clone-{n}.json").write_text(json.dumps(data)+"\n")
