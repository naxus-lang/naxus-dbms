"""Crash and visibility checks for the private WAL-first session only."""
import json
import os
import signal
import subprocess as sp
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from research.experiments.article_wal_probe import ROOT, Native, Session, build_session, deferred, require
from tests.integration.check_articles import pack, row
from tests.regression.check_article_head import check


def faults(root,edit):
    deferred(root,edit)
    edit("src/platform/common/io.c","#include <errno.h>","#define NX_FAULTS\n#include <errno.h>")
    # Target only the last request of the group, after 63 successful replies.
    edit("src/engine/wal/tree-wal.h",'if (getenv("NX_BULK_KILL")) {','if (seq==64 && getenv("NX_BULK_KILL")) {')
    edit("src/engine/wal/tree-wal.h",'boundary("wal-sync");','if (seq==64) boundary("wal-sync");')


def exercise(nx,point):
    model = {i:row(i,i%2,i) for i in (1,2,3)}
    nx.run("article-load",pack(model.values()))
    initial = pack(model.values())
    with sp.Popen([nx.exe,"tx-view"],cwd=nx.root,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE) as old:
        ready = json.loads(old.stderr.readline())
        token = ready["token"]
        with patch.dict(os.environ,NX_BULK_KILL=point):
            c = Session(nx.root,nx.exe)
        try:
            for j in range(1,64):
                model[2] = row(2,1,j,j,b"x"*512)
                c.apply((7,[model[2]]))
                require(c.query(2,2)[1]==pack([model[2]]),"own read")
            nx.run("tx-view",b"",9)  # live owner blocks a fresh external reader
            require((nx.root/"tree.nxb").read_bytes()[:4]==b"NXA2","early checkpoint")
            new = row(4,1,88)
            if point!="owner":
                try:
                    c.apply((6,[new]),(8,[(model[3][0],b"")]))
                except (RuntimeError,ConnectionResetError):
                    pass
                require(c.p.wait(timeout=10)==-signal.SIGKILL,point)
        finally:
            c.kill()
        out,_ = old.communicate(b"\x03",timeout=10)
        require(old.returncode==0 and out==initial,"old snapshot changed")
    if point=="owner":
        # Stop recovery once after data sync, then replay again.
        p = sp.run([nx.exe,"tx-view"],cwd=nx.root,input=b"",capture_output=True,timeout=10,
                   env=dict(os.environ,NX_BULK_KILL="wal-data"))
        require(p.returncode==-signal.SIGKILL,"recovery interruption")
    committed = point not in ("owner","wal-half")
    if committed:
        model[4] = new
        del model[3]
    for _ in range(2):
        check(nx,(token,63+committed),model)


def reuse_and_replay(nx):
    model = {i:row(i,i%2,i%97,0,bytes(512)) for i in range(1,501)}
    nx.run("article-load",pack(model.values()))
    c = Session(nx.root,nx.exe)
    token = c.version[0]
    try:
        for j in range(191):
            k = 1+(j*37)%500
            model[k] = row(k,1,j%97,j+1,b"w"*512)
            c.apply((7,[model[k]]))
            require(c.query(k,k)[1]==pack([model[k]]),"latest value")
        head = (nx.root/"tree.nxb").read_bytes()
        require(head[:4]==b"NXA3" and int.from_bytes(head[84:92],"big")==128,"cut position")
        # Fail after staging a valid edit. The previous 63 commits must survive.
        try:
            c.apply((7,[row(1,0,2)]),(6,[model[2]]))
        except (RuntimeError,ConnectionResetError):
            pass
        require(c.p.wait(timeout=10)==5,"expected duplicate insert error")
    finally:
        c.kill()
    check(nx,(token,191),model)
    check(nx,(token,191),model)


if __name__=="__main__":
    with TemporaryDirectory() as tmp:
        exe = Path(tmp)/"probe"
        build_session(ROOT,exe,faults)
        for point in ("owner","wal-half","wal-sync","wal-data","head","renamed","published","wal-reset"):
            with TemporaryDirectory() as root:
                nx = Native(Path(root))
                nx.exe = exe
                exercise(nx,point)
                print(point,"OK",flush=True)
        with TemporaryDirectory() as root:
            nx = Native(Path(root))
            nx.exe = exe
            reuse_and_replay(nx)
            print("reuse, rejected transaction and replay OK")
