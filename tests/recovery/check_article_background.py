"""Exercise two live WAL segments, interrupted recovery and reader isolation."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import subprocess as sp
from tempfile import TemporaryDirectory
from unittest.mock import patch

from research.experiments.article_background import ROOT, Shared, build_session, peers, require
from tests.regression.check_article_head import check
from tests.integration.check_articles import Native, pack, row


def faults(root,edit):
    peers(root,edit)
    edit("src/platform/common/io.c","#include <errno.h>","#define NX_FAULTS\n#include <errno.h>")
    # Hold the first worker until both WAL segments contain successful commits.
    edit("src/engine/wal/tree-wal.h",'while (getenv("NX_BULK_HOLD")) usleep(1000);',
         'while (getenv("NX_BULK_HOLD") && access("release",F_OK)) usleep(1000);')
    edit("src/engine/wal/tree-wal.h",'if (getenv("NX_BULK_KILL")) {','if (seq==128 && getenv("NX_BULK_KILL")) {')
    edit("src/engine/wal/tree-wal.h",'boundary("wal-sync");','if (seq==128) boundary("wal-sync");')


def edit_pair(c,j):
    a,b = (1,3) if j%2 else (3,1)
    c.write((a,1,2,j,b"new"),(2,1,3,j,b"x"*512),b)


def model(j):
    k = 1 if j%2 else 3
    return {k:row(k,1,2,j,b"new" if j else b""),2:row(2,1,3,j,b"x"*512)}


def expected(j):
    rows = model(j)
    return pack([rows[2],rows[1 if j%2 else 3]])


def seed(nx):
    nx.run("article-load",pack(v for _,v in sorted(model(0).items())))


def replay(nx,point,pin):
    seed(nx)
    old = None
    if pin:
        old = sp.Popen([nx.exe,"tx-view"],cwd=nx.root,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE)
        require(json.loads(old.stderr.readline())["seq"]==0,"old")
    try:
        with patch.dict(os.environ,NX_BULK_HOLD="1",NX_BULK_KILL=point):
            c = Shared(nx.root,nx.exe)
        try:
            token = c.version[0]
            for j in range(1,128):
                edit_pair(c,j)
                for reader in c.readers:
                    _,data,seq = reader.query(1,3)
                    require((seq,data)==(j,expected(j)),(point,seq,j))
            logs = [f.read_bytes() for f in (nx.root/"wal.d").iterdir()]
            require(sorted(int.from_bytes(x[16:24],"big") for x in logs if x)==[0,64],"two WALs")
            require((nx.root/"tree.nxb").read_bytes()[:4]==b"NXA2","worker advanced")
            if point in ("wal-half","wal-sync"):
                try:
                    edit_pair(c,128)
                except (RuntimeError,ConnectionResetError):
                    pass
            elif point=="owner":
                c.p.kill()
            else:
                (nx.root/"release").touch()
            require(c.p.wait(timeout=10)==-signal.SIGKILL,point)
        finally:
            c.kill()
        if pin:
            out,_ = old.communicate(b"\x03",timeout=10)
            require(old.returncode==0 and out==pack([model(0)[2],model(0)[3]]),"pinned data")
    finally:
        if old and old.poll() is None:
            old.kill()
            old.wait()
    if point=="owner":
        for stage in ("wal-data","renamed"):
            p = sp.run([nx.exe,"tx-view"],cwd=nx.root,input=b"",capture_output=True,timeout=10,
                       env=dict(os.environ,NX_BULK_KILL=stage))
            require(p.returncode==-signal.SIGKILL,"recovery "+stage)
    seq = 128 if point=="wal-sync" else 127
    for _ in range(2):
        check(nx,(token,seq),model(seq))


def concurrent(nx):
    seed(nx)
    c = Shared(nx.root,nx.exe)
    try:
        def read(reader):
            last = 0
            for _ in range(2048):
                _,data,seq = reader.query(1,3)
                require(last<=seq<=1024 and data==expected(seq),("torn generation",seq))
                last = seq
            return last
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(read,r) for r in c.readers]
            for j in range(1,1025):
                edit_pair(c,j)
            for f in futures:
                require(f.result()>0,"no concurrent reads")
        for r in c.readers:
            require(r.query(1,3)[1:]==(expected(1024),1024),"last generation")
        c.readers[0].close()
        edit_pair(c,1025)
        require(c.readers[1].query(1,3)[1:]==(expected(1025),1025),"reader disconnected")
        c.sock.shutdown(1)
        require(c.p.wait(timeout=10)==0,"shutdown")
        check(nx,c.version,model(1025))
    finally:
        c.kill()


if __name__=="__main__":
    with TemporaryDirectory() as tmp:
        exe = Path(tmp)/"probe"
        build_session(ROOT,exe,faults)
        for pin in (False,True):
            for point in ("owner","wal-half","wal-sync","wal-chunk","wal-written","wal-data",
                          "head","ready","renamed","published","wal-reset"):
                with TemporaryDirectory() as root:
                    nx = Native(Path(root))
                    nx.exe = exe
                    replay(nx,point,pin)
                    print(pin,point,"OK",flush=True)
        with TemporaryDirectory() as root:
            nx = Native(Path(root))
            nx.exe = exe
            concurrent(nx)
            print("concurrent readers OK")
