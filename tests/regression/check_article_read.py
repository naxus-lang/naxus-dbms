"""Derived public rows must follow the same commits as the durable tree."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import time
import struct
from tempfile import TemporaryDirectory
from unittest.mock import patch

from tests.recovery import check_article_background as faults
from research.experiments.article_background import Shared, ROOT, build_session, require
from research.cache.article_read import MAX, optimize
from tests.regression.check_article_head import check
from tests.integration.check_articles import Native, pack, request, row


class Warm(Shared):
    def __init__(self,root,exe):
        super().__init__(root,exe)
        self.query(1,MAX)


def compare(c,model):
    for lo,hi,state,minimum in ((1,MAX,1,0),(1,2,1,22),(1,MAX,1,96),(2,4,0,0),(2,MAX,2,0)):
        want = [r for i,r in model.items() if lo<=i<=hi and (state==2 or r[1][0]==state) and r[1][1]>=minimum]
        expected = pack(sorted(want,key=lambda r:(-r[1][1],r[0])))
        for hint in (0,1,2):
            reader = c.readers[hint%2]
            reader.sock.sendall(request(hint,lo,hi,state,minimum))
            seq,header,size = struct.unpack(">Q19sI",reader.stream.read(31))
            require(seq==c.version[1] and header+reader.stream.read(size+2)==expected,(lo,hi,hint))


def differential(nx):
    model = {i:row(i,0,1) for i in range(1,5)}
    nx.run("article-load",pack(model.values()))
    c = Shared(nx.root,nx.exe)
    try:
        require(c.query(1,3)[1]==pack([]),"cold")
        compare(c,model)
        for j in range(12):
            model[2] = row(2,j%2,22,j,bytes(512))
            model[3] = row(3,1,22,j,b"")
            c.apply((7,[model[2],model[3]]))
            compare(c,model)
        for i in (1,4):
            model[i] = row(i,1,96)
            c.apply((7,[model[i]]))
            compare(c,model)
        # With PUBLIC_LIMIT=3 the previous operation must have bypassed
        # the cache. A failed group must not leave any provisional values.
        try:
            c.apply((7,[row(1,0,1)]),(6,[model[2]]))
        except (RuntimeError,ConnectionResetError):
            pass
        require(c.p.wait(timeout=10)==5,"duplicate accepted")
    finally:
        c.kill()
    check(nx,c.version,model)
    fresh = Warm(nx.root,nx.exe)
    try:
        compare(fresh,model)
    finally:
        fresh.kill()


def stalled_sync(nx):
    faults.seed(nx)
    c = Warm(nx.root,nx.exe)
    try:
        (nx.root/"pause").touch()
        with ThreadPoolExecutor(max_workers=1) as pool:
            f = pool.submit(faults.edit_pair,c,1)
            try:
                deadline = time.monotonic()+5
                while not (nx.root/"waiting").exists():
                    require(time.monotonic()<deadline,"sync never reached")
                    time.sleep(.001)
                for r in c.readers:
                    r.sock.settimeout(3)
                    require(r.query(1,3)[1:]==(faults.expected(0),0),"uncommitted")
                require(not f.done(),"early commit")
            finally:
                (nx.root/"pause").unlink()
            f.result()
            for r in c.readers:
                require(r.query(1,3)[1:]==(faults.expected(1),1),"stale after sync")
    finally:
        c.kill()


def disconnect(nx):
    faults.seed(nx)
    c = Shared(nx.root,nx.exe)
    try:
        c.readers[0].close()
        r = c.readers[1]
        require(r.query(1,MAX)[1:]==(faults.expected(0),0),"initial read")
        faults.edit_pair(c,1)
        require(r.query(1,3)[1:]==(faults.expected(1),1),"reader handoff")
    finally:
        c.kill()


def limits(nx):
    model = {i:row(i,1,i%4,i,bytes(512)) for i in range(1,66)}
    nx.run("article-load",pack(model.values()))
    c = Warm(nx.root,nx.exe)
    try:
        compare(c,model)
        for n in (8,9):
            expected = pack(sorted(list(model.values())[:n],key=lambda r:(-r[1][1],r[0])))
            require(c.query(1,n)[1]==expected,"worker limit")
        model = {i:row(i,1,96) for i in model}
        c.apply((7,list(model.values())))
        compare(c,model)
    finally:
        c.kill()


def suite(configure_cache=optimize,reader=Warm):
    with TemporaryDirectory() as tmp:
        exe = Path(tmp)/"probe"
        def configure(root,edit):
            faults.faults(root,edit)
            configure_cache(root,edit)
            edit("src/engine/wal/tree-wal.h","    if (syncfd(active->fd)) exit(8);", """
    if (!access("pause",F_OK)) {
        int fd = open("waiting",O_CREAT|O_WRONLY,0600);
        if (fd<0) exit(7);
        close(fd);
        while (!access("pause",F_OK)) usleep(1000);
    }
    if (syncfd(active->fd)) exit(8);""")
            edit("src/platform/common/io.c","#define NX_FAULTS","#define PUBLIC_LIMIT 3\n#define NX_FAULTS")
        build_session(ROOT,exe,configure)
        with patch.object(faults,"Shared",reader), patch(__name__+".Warm",reader):
            for pin in (False,True):
                for point in ("owner","wal-half","wal-sync","wal-chunk","wal-written","wal-data",
                              "head","ready","renamed","published","wal-reset"):
                    with TemporaryDirectory() as root:
                        nx = Native(Path(root))
                        nx.exe = exe
                        faults.replay(nx,point,pin)
            for test in (faults.concurrent,differential,stalled_sync,disconnect):
                with TemporaryDirectory() as root:
                    nx = Native(Path(root))
                    nx.exe = exe
                    test(nx)
        def normal(root,edit):
            faults.peers(root,edit)
            configure_cache(root,edit)
        build_session(ROOT,exe,normal)
        with TemporaryDirectory() as root:
            nx = Native(Path(root))
            nx.exe = exe
            limits(nx)
        print("warm crash/replay x22, concurrent readers, plans and overflow OK")


if __name__=="__main__":
    suite()
