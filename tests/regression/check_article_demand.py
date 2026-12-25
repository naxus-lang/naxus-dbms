"""Bounded fills, generation matching, and original-reader compatibility."""
from pathlib import Path
from tempfile import TemporaryDirectory
import struct

from research.experiments.article_background import Shared, ROOT, build_session, peers, require
from research.cache.article_demand import demand, cluster_load, prefix
from tests.regression.check_article_read import suite, compare
from tests.integration.check_articles import Native, MAX, row, pack, request


class Small(Shared):
    def __init__(self,root,exe):
        super().__init__(root,exe)
        self.query(1,3)


def packed(root,edit):
    demand(root,edit)
    cluster_load(root,edit)
    prefix(root,edit)


def partial(nx):
    model = {i:row(i,int(i%3==0),i%97,i,bytes(i%513)) for i in range(1,1201)}
    model[MAX] = row(MAX,1,96,0,b"last")
    nx.run("article-load",pack(model.values()))
    # The existing binary must read all initial rows, including private ones.
    want = pack(model.values())
    require(Native(nx.root).view(b"\x03")[1]==want,"original reader")
    c = Shared(nx.root,nx.exe)
    try:
        def query(lo,hi,minimum=0):
            r = c.readers[lo%2]
            r.sock.sendall(request(0,lo,hi,1,minimum))
            seq,header,size = struct.unpack(">Q19sI",r.stream.read(31))
            rows = [v for i,v in model.items() if lo<=i<=hi and v[1][0] and v[1][1]>=minimum]
            want = pack(sorted(rows,key=lambda v:(-v[1][1],v[0])))
            require(seq==c.version[1] and header+r.stream.read(size+2)==want,(seq,lo,hi))
        query(1,20,95)
        query(1,2)
        query(10,16)
        query(1,16,2)
        query(4,9)
        query(3,3)
        query(1,16)
        query(9,101,15)
        query(9,101)
        # Exactly one new public body in the suffix. A tree walk of
        # the whole range would fetch 34 values. Repeating must cost zero.
        marker = nx.root/"count"
        marker.touch()
        query(1,102)
        query(1,102)
        require(marker.read_bytes()==b"x","overlap reread")
        marker.unlink()
        query(MAX,MAX)
        query(1201,1300)
        model[1202] = row(1202,1,14)
        model[1] = row(1,1,96)
        model[3] = row(3,0,1)
        model[800] = row(800,1,95)
        deleted = model.pop(12)
        c.apply((6,[model[1202]]),(7,[model[i] for i in (1,3,800)]),(8,[(deleted[0],b"")]))
        for lo,hi in [(1,2),(1,16),(1201,1300),(780,830),(8,801),(1,1202)]:
            query(lo,hi)
            query(lo,hi,20)
        compare(c,model)
    finally:
        c.kill()


if __name__=="__main__":
    suite(packed,Small)
    with TemporaryDirectory() as tmp:
        exe = Path(tmp)/"partial"
        def configure(root,edit):
            peers(root,edit)
            packed(root,edit)
            edit("src/platform/common/io.c","    if (s == 36) {","""    if (s == 36) {
        if (mode==5 && !access("count",F_OK)) {
            int fd = open("count",O_WRONLY|O_APPEND);
            if (fd<0 || write(fd,"x",1)!=1 || close(fd)) exit(7);
        }""")
        build_session(ROOT,exe,configure)
        with TemporaryDirectory() as root:
            nx = Native(Path(root))
            nx.exe = exe
            partial(nx)
    print("partial public ranges and packed import OK")
