"""Process crash boundaries for the opt-in paired article manifest."""
from pathlib import Path
import json
import os
import shutil
import signal
import struct
import subprocess as sp
from tempfile import TemporaryDirectory
from zlib import crc32

from tests.regression import check_article_index
from tests.integration import check_articles
from tests.concurrency import check_transactions
from tests.fixtures import cluster
from tools.build.build import ROOT,build
from tests.integration.check_articles import Native,pack,require,row,transaction,request

POINTS = ("tx-staged","wal-half","wal-sync","wal-chunk","wal-written","wal-data",
          "slot-tag","slot-half","slot-written","head","published","wal-reset","wal-reserved")


class Paired(Native):
    def __init__(self, root, exe):
        super().__init__(root)
        self.exe = exe

    def run(self,command,data,code=0):
        if command=="article-load":
            command = "article-load-paired"
        return super().run(command,data,code)


def crash(nx,command,tx,point):
    p = sp.run([nx.exe,command],input=tx,capture_output=True,cwd=nx.root,timeout=30,
               env=dict(os.environ,NX_BULK_KILL=point))
    require(p.returncode==-signal.SIGKILL,(point,p.returncode,p.stderr[-400:]))


def copied(root,seed):
    nx = Paired(Path(root)/"table",seed.exe)
    shutil.copytree(seed.root,nx.root)
    return nx


def check(nx,v,model):
    result = nx.view(b"\x03"+request(0)+request(1)+request(2))
    ordered = [model[i] for i in sorted(model)]
    public = sorted([r for r in ordered if r[1][0]],key=lambda r:(-r[1][1],r[0]))
    require(result[:2]==(v,pack(ordered)+pack(public)*3),("values, order or version",v,result[0]))
    require(all(f.stat().st_size==0 for f in (nx.root/"wal.d").iterdir()),"WAL not empty")


def boundaries(seed,model):
    seed.run("article-load",pack(model.values()))
    v = seed.view()[0]
    new,change = row(4,1,96),row(2,1,96,1,b"x"*512)
    add,update,delete = (6,[new]),(7,[change]),(8,[(model[3][0],b"")])
    for ops in ((add,),(update,),(delete,),(add,update,delete)):
        changed = dict(model)
        if add in ops: changed[4] = new
        if update in ops: changed[2] = change
        if delete in ops: del changed[3]
        tx = transaction(v,*ops)
        for point in POINTS:
            with TemporaryDirectory() as tmp:
                nx = copied(tmp,seed)
                head = nx.root/"tree.nxb"
                before = head.stat().st_ino
                crash(nx,"article-apply",tx,point)
                if point in ("slot-half","slot-written"):
                    data = head.read_bytes()
                    pos = 16384+int.from_bytes(data[12:20],"big")
                    length = int.from_bytes(data[pos:pos+8],"big")
                    image = data[pos+16:pos+16+length]
                    valid = crc32(image[:28]+image[32:])==int.from_bytes(image[28:32],"big")
                    require(valid==(point=="slot-written"),("unexpected slot state",point))
                applies = point not in ("tx-staged","wal-half")
                check(nx,(v[0],v[1]+applies),changed if applies else model)
                require(before==head.stat().st_ino,("replaced head",point))
        with TemporaryDirectory() as tmp:
            nx = copied(tmp,seed)
            crash(nx,"article-apply",tx,"slot-half")
            crash(nx,"tx-view",b"","slot-half")
            check(nx,(v[0],v[1]+1),changed)
            check(nx,(v[0],v[1]+1),changed)


def damaged(seed,model):
    v = seed.view()[0]
    changed = {**model,2:row(2,1,55,3,b"y"*512)}
    tx = transaction(v,(7,[changed[2]]))
    for fault in ("absent","truncated","payload","header","token","sequence","two-logs"):
        with TemporaryDirectory() as tmp:
            nx = copied(tmp,seed)
            crash(nx,"article-apply",tx,"slot-half")
            log, = [f for f in (nx.root/"wal.d").iterdir() if f.stat().st_size]
            saved = log.read_bytes()
            bad = bytearray(saved)
            other = log.with_name("a" if log.name=="b" else "b")
            if fault=="absent": bad.clear()
            elif fault=="truncated": bad.pop()
            elif fault in ("token","sequence"):
                bad[8 if fault=="token" else 16] ^= 1
                struct.pack_into(">I",bad,44,crc32(bad[:44]))
            elif fault=="two-logs": other.write_bytes(saved)
            else: bad[3 if fault=="header" else -1] ^= 1
            log.write_bytes(bad)
            nodes, = nx.root.glob("nodes.*")
            before = nodes.read_bytes()
            nx.run("tx-view",b"",2)
            require(nodes.read_bytes()==before and log.read_bytes()==bad,"destructive repair")
            if fault=="two-logs": other.write_bytes(b"")
            log.write_bytes(saved)
            check(nx,(v[0],v[1]+1),changed)
    with TemporaryDirectory() as tmp:
        nx = copied(tmp,seed)
        nx.run("article-apply",tx)
        head = nx.root/"tree.nxb"
        saved = head.read_bytes()
        stride = int.from_bytes(saved[12:20],"big")
        first,second = 16384,16384+stride
        for offsets in ((4,),(first,),(second+16+28,),(first+16+28,second+16+28)):
            bad = bytearray(saved)
            for off in offsets:
                bad[off] ^= 1
            head.write_bytes(bad)
            nx.run("tx-view",b"",2)
            require(head.read_bytes()==bad,"silent rollback")
        head.write_bytes(saved[:-1])
        nx.run("tx-view",b"",2)
        head.write_bytes(saved)
        check(nx,(v[0],v[1]+1),changed)
        os.link(head,nx.root/"alias")
        nx.run("tx-view",b"",2)


def pinned(nx,model):
    v = nx.view()[0]
    initial = pack(model.values())
    head = nx.root/"tree.nxb"
    inode = head.stat().st_ino
    with sp.Popen([nx.exe,"tx-view"],cwd=nx.root,stdin=sp.PIPE,stdout=sp.PIPE,stderr=sp.PIPE) as old:
        try:
            ready = json.loads(old.stderr.readline())
            require((ready["token"],ready["seq"])==v,"initial generation")
            for i in range(1,7):
                model[2] = row(2,i%2,i,i,b"update")
                op = (7,[model[2]])
                current = (v[0],v[1]+i-1)
                nx.run("article-apply",transaction(current,op))
                nx.run("article-apply",transaction(v,op),10)
                check(nx,(v[0],v[1]+i),model)
            # Overwrite both previously used slots with an older reader alive.
            # A tag alone can leave an intact older image of exactly the same size.
            for i,point in enumerate(("slot-tag","slot-half","slot-half","slot-written"),7):
                current = (v[0],v[1]+i-1)
                model[2] = row(2,i%2,i,i,b"changed")
                tx = transaction(current,(7,[model[2]]))
                crash(nx,"article-apply",tx,point)
                log, = [f for f in (nx.root/"wal.d").iterdir() if f.stat().st_size]
                require(int.from_bytes(log.read_bytes()[4:8],"big")==11,"append replay expected")
                check(nx,(v[0],v[1]+i),model)
            out,_ = old.communicate(b"\x03",timeout=30)
            require(old.returncode==0 and out==initial,"pinned view changed")
            require(head.stat().st_ino==inode,"unexpected replacement")
        finally:
            if old.poll() is None: old.kill()
    for cmd in ("tx-commit","tx-apply","wal-elastic","tx-replace-if"):
        nx.run(cmd,b"",2)


def growth(exe):
    with TemporaryDirectory() as tmp:
        seed = Paired(Path(tmp),exe)
        model = {i:row(i,1,i%97,1,bytes(512)) for i in range(1,5001)}
        seed.run("article-load",pack(model.values()))
        v = seed.view()[0]
        tx = transaction(v,(8,[(model.pop(i)[0],b"") for i in range(2,5001,2)]))
        for point in ("head","ready","renamed","published",None):
            with TemporaryDirectory() as folder:
                nx = copied(folder,seed)
                head = nx.root/"tree.nxb"
                initial = head.stat()
                if point:
                    crash(nx,"article-apply",tx,point)
                else:
                    nx.run("article-apply",tx)
                check(nx,(v[0],v[1]+1),model)
                require(head.stat().st_size>initial.st_size and head.stat().st_ino!=initial.st_ino,
                        ("capacity growth",point,initial.st_size,head.stat().st_size))
                inode = head.stat().st_ino
                updated = {**model,1:row(1,0,12,2,b"edited")}
                nx.run("article-apply",transaction((v[0],v[1]+1),(7,[updated[1]])))
                check(nx,(v[0],v[1]+2),updated)
                require(head.stat().st_ino==inode,"did not reuse grown slots")


def main():
    with TemporaryDirectory() as tmp,cluster.cluster() as db:
        project = Path(tmp)
        shutil.copy(ROOT/"naxus.toml",project)
        shutil.copytree(ROOT/"src",project/"src")
        build(ROOT/".work/sdk",project=project,faults=True)
        for profile in ("debug","release"):
            exe = project/"out"/profile/"kv-bulk"
            for test in (check_article_index.deltas,lambda nx:check_articles.small(db,nx)):
                with TemporaryDirectory() as root:
                    test(Paired(Path(root),exe))
            with TemporaryDirectory() as root:
                nx = Paired(Path(root),exe)
                model = {i:row(i,i%2,i) for i in (1,2,3)}
                boundaries(nx,model)
                damaged(nx,model)
                pinned(nx,model)
            growth(exe)
            print(profile,"paired crash, corruption, pinned, growth, plans and PG OK",flush=True)
            with TemporaryDirectory() as root:
                check_transactions.verify(exe,Path(root),True)
            with TemporaryDirectory() as root:
                nx = Native(Path(root))
                nx.exe = exe
                check_article_index.verify(nx)
            print(profile,"existing KV and NXA OK",flush=True)


if __name__=="__main__":
    main()
