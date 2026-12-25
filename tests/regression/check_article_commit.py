"""Crash, replay and publication checks for the isolated explicit commit trial."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess as sp
from tempfile import TemporaryDirectory

from tests.regression import check_article_index
from tests.concurrency import check_transactions
from tools.build.build import ROOT, build
from research.experiments.article_commit_probe import variant
from tests.integration.check_articles import Native, row, pack, require, transaction

POINTS = ("tx-staged","wal-half","wal-sync","wal-written","wal-data",
          "head","ready","renamed","published","wal-reset")


def fault_build(root, mask):
    shutil.copytree(ROOT/"src",root/"src")
    shutil.copy(ROOT/"naxus.toml", root)
    shutil.copytree(ROOT/"examples", root/"examples")

    def edit(name, old, new):
        path = root/name
        text = path.read_text()
        require(text.count(old)==1,(name,old))
        path.write_text(text.replace(old,new))

    variant(edit,mask)
    build(ROOT/".work/sdk",project=root,source=root,faults=True)
    return root/"out"


def killed(nx, tx, point):
    result = sp.run([nx.exe,"article-apply"],input=tx,cwd=nx.root,capture_output=True,
                    env=dict(os.environ,NX_BULK_KILL=point),timeout=30)
    require(result.returncode==-signal.SIGKILL,(point,result.stderr[-500:]))


def singles(base, candidate):
    # Identical log bytes and redo, including append-only placement with a reader.
    old, new = row(1,0,1), row(1,1,90,1,bytes(512))
    add = row(2,1,80,1,b"new")
    with TemporaryDirectory() as tmp:
        seed = Native(Path(tmp))
        seed.exe = base
        seed.run("article-load",pack([old]))
        v = seed.view()[0]
        # A count of one can never bypass length, type or row validation.
        seed.exe = candidate
        valid = transaction(v,(7,[new]))
        trailing = transaction(v,(7,[new]),(6,[add]))
        invalid = [valid[:-1],valid+b"!",valid[:16]+check_transactions.block(b"abc"),
                   trailing[:20]+struct.pack(">I",1)+trailing[24:],
                   transaction(v,(7,[row(1,2,0)])),transaction(v,(8,[old]))]
        for bad in invalid:
            seed.run("article-apply",bad,2)
        seed.run("article-apply",transaction(v,(6,[old])),5)
        require(seed.view(b"\x03")[:2]==(v,pack([old])),"invalid single operation published")
        for op, rows, after in ((6,[add],[old,add]),(7,[new],[new]),(8,[(old[0],b"")],[])):
            tx = transaction(v,(op,rows))
            for pinned in (False,True):
                logs = []
                for writer,reader in ((base,candidate),(candidate,base)):
                    with TemporaryDirectory() as folder:
                        nx = Native(Path(folder)/"db")
                        shutil.copytree(seed.root,nx.root)
                        nx.exe = writer
                        with ExitStack() as stack:
                            if pinned:
                                p = stack.enter_context(sp.Popen([writer,"tx-view"],cwd=nx.root,
                                            stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE))
                                stack.callback(p.kill)
                                ready = json.loads(p.stderr.readline())
                                require((ready["token"],ready["seq"])==v,"reader")
                            killed(nx,tx,"wal-sync")
                            if pinned:
                                out,_ = p.communicate(b"\x03",timeout=20)
                                require(p.returncode==0 and out==pack([old]),"pinned reader")
                        log, = [f.read_bytes() for f in (nx.root/"wal.d").iterdir() if f.stat().st_size]
                        require(struct.unpack_from(">I",log,4)[0]==10+pinned,(op,pinned))
                        logs.append(log)
                        nx.exe = reader
                        require(nx.view(b"\x03")[:2]==((v[0],v[1]+1),pack(after)),"redo")
                require(logs[0]==logs[1],(op,pinned,"WAL bytes"))
            for point in POINTS:
                with TemporaryDirectory() as folder:
                    nx = Native(Path(folder)/"db")
                    shutil.copytree(seed.root,nx.root)
                    nx.exe = candidate
                    killed(nx,tx,point)
                    committed = point not in ("tx-staged","wal-half")
                    nx.exe = base
                    expected = pack(after if committed else [old])
                    require(nx.view(b"\x03")[:2]==((v[0],v[1]+committed),expected),(op,point))


def collision(exe):
    for symlink in (False,True):
        with TemporaryDirectory() as tmp:
            nx = Native(Path(tmp))
            nx.exe = exe
            nx.run("article-load",pack([row(1,0,0)]))
            v = nx.view()[0]
            reserved = nx.root/".bulk.next"
            guard = reserved
            if symlink:
                guard = nx.root/"guard"
                reserved.symlink_to(guard)
            guard.write_bytes(b"sentinel")
            new = row(1,1,11)
            with (nx.root/"tree.nxb").open("rb") as before:
                nx.run("article-apply",transaction(v,(7,[new])))
                require(os.fstat(before.fileno()).st_ino!=(nx.root/"tree.nxb").stat().st_ino,
                        "head inode reused")
            require(reserved.is_symlink()==symlink and reserved.read_bytes()==b"sentinel","collision")
            require(nx.view(b"\x03")[:2]==((v[0],v[1]+1),pack([new])),"fallback")


def main():
    with TemporaryDirectory() as tmp:
        initial = fault_build(Path(tmp)/"base",0)
        combined = fault_build(Path(tmp)/"all",7)
        for profile in ("debug","release"):
            base, candidate = (root/profile/"kv-bulk" for root in (initial,combined))
            with TemporaryDirectory() as db:
                check_transactions.verify(candidate,Path(db),True)
            for test in (check_article_index.verify,check_article_index.deltas):
                with TemporaryDirectory() as db:
                    nx = Native(Path(db))
                    nx.exe = candidate
                    test(nx)
            check_article_index.cross_replay(base,candidate)
            check_article_index.cross_replay(candidate,base)
            singles(base,candidate)
            collision(candidate)
            print(profile,"commit crash, replay, collision and snapshot checks OK",flush=True)


if __name__=="__main__":
    main()
