"""Private benchmark adapters. Neither the server CLI nor the shipping SDK changes."""
import ctypes as C
from pathlib import Path
import shutil
import socket
import struct
import subprocess as sp
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now, sleep

from tools.build.build import ROOT, build
from tests.integration.check_articles import require, request, row, transaction, pack

OUT = ROOT/"out/article-soak"
EXE = OUT/"session"


def build_session(source=ROOT, destination=EXE, instrument=None):
    # In an isolated copy, frame existing article-apply and query requests
    # over a single exclusive connection. Preserve all storage and sync calls.
    OUT.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        shutil.copytree(source/"src", root/"src")
        shutil.copytree(source/"research/cache",root/"research/cache",ignore=shutil.ignore_patterns("*.py", "__pycache__"))
        shutil.copy(source/"naxus.toml", root)
        shutil.copytree(source/"examples", root/"examples")

        def edit(name, old, new):
            path = root/name
            s = path.read_text()
            require(s.count(old) == 1, (name, old))
            path.write_text(s.replace(old, new))

        group = "src/engine/transaction/group.h"
        edit(group, "if (session==TX_VIEW) {", """if (session==TX_APPLY) {
        if (!receive_bytes(h,1,1)) return 0;
        if (h[0]==5) {
            memset(wire,0,18);
            receive_bytes(wire,3,0);
            receive_bytes(wire+6,4,0);
            receive_bytes(wire+14,4,0);
            length = 18;
            return mode = 5;
        }
        if (h[0]!=6) exit(2);
    }
    if (session==TX_VIEW) {""")
        edit(group, "if (receive_bytes(h,1,1)) exit(2);", "/* framed by block length */")
        edit(group, "session_done = 1;", """unsigned char ack[8];
        pack(ack,8,seq);
        if (fwrite(ack,1,8,stdout)!=8 || fflush(stdout)) exit(7);""")
        edit("src/engine/wal/tree-wal.h", "if (session) start_session();", """if (session) start_session();
            unsigned char hello[16];
            pack(hello,8,token);
            pack(hello+8,8,seq);
            if (fwrite(hello,1,16,stdout)!=16 || fflush(stdout)) exit(7);""")
        edit("examples/articles/output.h", "if (score>96) exit(2);", """if (score>96) exit(2);
    if (score==96) {
        unsigned char len[4];
        pack(len,4,article_bytes);
        if (fwrite(len,1,4,stdout)!=4) exit(7);
    }""")
        if instrument:
            instrument(root, edit)
        build(ROOT/".work/sdk", project=root, source=root)
        shutil.copy(root/"out/release/kv-bulk", destination)


class Session:
    def __init__(self, root, exe=EXE):
        self.sock, child = socket.socketpair()
        self.sock.settimeout(60)
        with child:
            self.p = sp.Popen([exe, "article-apply"], cwd=root, stdin=child,
                              stdout=child, stderr=sp.DEVNULL)
        self.pid = self.p.pid
        self.stream = self.sock.makefile("rb")
        try:
            self.version = struct.unpack(">QQ", self.read(16))
        except BaseException:
            self.kill()
            raise

    def read(self, n):
        data = self.stream.read(n)
        if len(data) != n:
            raise RuntimeError(("short reply", len(data), n, self.p.poll()))
        return data

    def write(self, add, change, delete):
        return self.apply((6, [row(*add)]), (7, [row(*change)]),
                          (8, [(struct.pack(">I", delete), b"")]))

    def apply(self, *ops):
        data = b"\x06"+transaction(self.version, *ops)
        start = now()
        self.sock.sendall(data)
        ack = self.read(8)
        ns = now()-start
        token, seq = self.version
        require(struct.unpack(">Q", ack)[0] == seq+1, "wrong sequence")
        self.version = token, seq+1
        return ns

    def query(self, lo, hi):
        data = request(0, lo, hi)
        start = now()
        self.sock.sendall(data)
        header = self.read(23)
        result = self.read(struct.unpack(">I", header[-4:])[0]+2)
        return now()-start, header[:19]+result

    def kill(self):
        self.p.kill()
        self.p.wait(timeout=20)
        self.stream.close()
        self.sock.close()


# Binary parameters and binary results over a persistent private Unix socket.
P, S, I = C.c_void_p, C.c_char_p, C.c_int
lib = C.CDLL(str(Path(sp.check_output(["pg_config", "--libdir"], text=True).strip())/"libpq.dylib"))


def bind(name, result, *args):
    f = getattr(lib, "PQ"+name)
    f.argtypes, f.restype = args, result
    return f


connect = bind("connectdb", P, S)
status = bind("status", I, P)
finish = bind("finish", None, P)
pid = bind("backendPID", I, P)
prepare = bind("prepare", P, P, S, S, I, P)
execute = bind("execPrepared", P, P, S, I, P, P, P, I)
result_status = bind("resultStatus", I, P)
error = bind("errorMessage", S, P)
clear = bind("clear", None, P)
count = bind("ntuples", I, P)
value = bind("getvalue", P, P, I, I)
length = bind("getlength", I, P, I, I)

WRITE = b"""WITH added AS (INSERT INTO articles VALUES ($1,$2,$3,$4,$5) RETURNING id),
changed AS (UPDATE articles SET published=$7,score=$8,revision=$9,body=$10 WHERE id=$6 RETURNING id),
removed AS (DELETE FROM articles WHERE id=$11 RETURNING id)
SELECT 1 FROM added,changed,removed"""
READ = b"""SELECT id,published,score,revision,body FROM articles
WHERE published=1 AND id BETWEEN $1 AND $2 AND score>=0 ORDER BY score DESC,id"""


class Pg:
    def __init__(self, db, statements=()):
        dsn = f"host={db.root} port=55439 user=nxbench dbname=postgres".encode()
        until = now()+60_000_000_000
        while True:
            self.c = connect(dsn)
            if status(self.c) == 0:
                break
            reason = error(self.c)
            finish(self.c)
            if now() > until:
                raise RuntimeError(reason)
            sleep(.001)
        self.pid = pid(self.c)
        for name, sql in [(b"w", WRITE), (b"r", READ), *statements]:
            r = prepare(self.c, name, sql, 0, None)
            require(result_status(r) == 1, error(self.c))
            clear(r)

    def run(self, name, args):
        n = len(args)
        data = (S*n)(*args)
        lens = (I*n)(*map(len, args))
        formats = (I*n)(*([1]*n))
        start = now()
        r = execute(self.c, name, n, data, lens, formats, 1)
        ns = now()-start
        require(result_status(r) == 2, error(self.c))
        return ns, r

    def write(self, add, change, delete):
        args = []
        for record in (add, change):
            args.extend(struct.pack(">"+t, x) for t,x in zip("IhhI", record))
            args.append(record[4])
        args.append(struct.pack(">I", delete))
        ns, r = self.run(b"w", args)
        require(count(r) == 1, "missing write")
        clear(r)
        return ns

    def query(self, lo, hi):
        ns, r = self.run(b"r", [struct.pack(">I", x) for x in (lo, hi)])
        rows = []
        for i in range(count(r)):
            fields = [C.string_at(value(r,i,k), length(r,i,k)) for k in range(5)]
            rows.append(row(*(int.from_bytes(x, "big") for x in fields[:4]), fields[4]))
        clear(r)
        return ns, pack(rows)

    def close(self):
        finish(self.c)


def full_rebuild(root, edit):
    """Only in a temporary benchmark copy, hold routing and page layout fixed."""
    for op in ("insert", "update", "delete"):
        path = root/"src/engine"/op/(op+"-tree.nx")
        lines = path.read_text().splitlines(keepends=True)
        kept = [line for line in lines if not any(name in line for name in
                ("bk_article_run", "bk_article_add", "bk_update_patch",
                 "bk_update_seed", "bk_update_directory"))]
        require(len(lines)-len(kept)==(6 if op=="update" else 3),op)
        path.write_text("".join(kept))
    marker = "    bk_set(s,bytes-4,4,crc32(0,data,(uInt)bytes-4));"
    edit("src/platform/common/io.c",marker,
         "    if (article_index && s>=19 && s<=34) article_seal(s,data,bytes,together,unpack(data+8,4));\n"+marker)
