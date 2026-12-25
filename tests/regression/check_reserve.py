"""Check zero EOF reservations, fallback, torn deletes, and bidirectional NWR5 replay."""
import os
from pathlib import Path
import shutil
import signal
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.build import build, ROOT
from tests.integration.check_bulk import pack, require
from benchmarks.workloads.compare_tree_wal import client


def verify(exe,prior,folder,fail=False,kill=None):
    d = Path(folder)
    result = d/"result"
    db = {i.to_bytes(4,"big"):b"x"*64 for i in range(1000)}
    sp.run([exe,"load-reuse"],cwd=d,input=pack(sorted(db.items())),capture_output=True,timeout=20,check=True)
    env = dict(os.environ,NX_WAL_RESERVE_MIB="8")
    if fail:
        env["NX_BULK_NO_RESERVE"] = "1"
    keys = list(db)[::3]
    (d/"batch").write_bytes(pack([(key,b"") for key in keys]))
    if kill:
        env["NX_BULK_KILL"] = kill
        p = sp.run([exe,"wal-elastic"],cwd=d,input=bytes([8,9]),capture_output=True,env=env,timeout=20)
        require(p.returncode==-signal.SIGKILL,(kill,p.returncode))
    else:
        with client(d,result,"wal-elastic",exe,env) as c:
            require(c.initial["attempts"]==2,c.initial)
            require(c.initial["errors"]==(2 if fail else 0),c.initial)
            require(fail or c.initial["reserved"]>=16*1024**2,c.initial)
            require(all(f.stat().st_size==0 for f in (d/"wal.d").iterdir()),"EOF")
            m = c.request(8)
            require(m["wal_calls"]==1 and m["rows"]==1000-len(keys),m)
    if kill!="wal-half":
        for key in keys:
            del db[key]
    with client(d,result,"wal-elastic",prior) as c:
        c.request(9)
        c.request(3)
        require(c.initial["seq"]==int(kill!="wal-half"),"sequence")
    require(result.read_bytes()==pack(sorted(db.items())),"after delete")
    key = min(db)
    (d/"batch").write_bytes(pack([(key,b"")]))
    with client(d,result,"wal-elastic",prior) as c:
        c.request(8)
    del db[key]
    env.pop("NX_BULK_KILL",None)
    with client(d,result,"wal-elastic",exe,env) as c:
        require(c.initial["replayed"]==1,c.initial)
        c.request(9)
        c.request(3)
    require(result.read_bytes()==pack(sorted(db.items())),"old WAL")
    require(all(f.stat().st_size==0 for f in (d/"wal.d").iterdir()),"drained EOF")
    require(len(c.jobs)==1 and bool(c.jobs[0]["reserve_errno"])==fail,c.jobs)


if __name__=="__main__":
    from research.storage.reserve_probe import OUT
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copytree(ROOT/"src",project/"src")
        shutil.copyfile(ROOT/"naxus.toml",project/"naxus.toml")
        build(ROOT/".work/sdk",project=project,faults=True)
        for profile in ("debug","release"):
            for fail,kill in ((False,None),(True,None),(False,"wal-half"),
                              (False,"wal-sync"),(False,"wal-reserved")):
                with TemporaryDirectory() as d:
                    verify(project/"out"/profile/"kv-bulk",OUT/"split",d,fail,kill)
            print(profile,"reserve, fallback, cross-version delete, three kills OK")
