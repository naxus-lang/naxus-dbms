"""Differential checks for arbitrary-position mutations in the native index."""
import json
from pathlib import Path
from random import Random
import subprocess as sp
import zlib
from tempfile import TemporaryDirectory

from tools.build.build import ROOT
from tests.integration.check_bulk import EMPTY, pack, require


def key(i):
    return i.to_bytes(8, "big")


def check(exe, root, split):
    db = {}
    head = root/"tree.nxb"
    commits = 0

    def call(mode, wire=b"", expected=0):
        if split and mode in ("load","replace"):
            mode += "-split"
        p = sp.run([exe,mode], cwd=root, input=wire, capture_output=True, timeout=45)
        require(p.returncode == expected, (mode, p.returncode, expected, p.stderr[:160]))
        return p

    def scan():
        p = call("scan")
        require(p.stdout == pack(sorted(db.items())), "full scan")
        m = json.loads(p.stderr)
        require(m["rows"] == len(db) and m["reads"] == m["blocks"]+1+(len(db) if split else 0), m)
        return m

    def change(mode, data):
        nonlocal commits
        m = json.loads(call(mode, pack(data)).stderr)
        if mode in ("load", "replace"):
            db.clear()
        for k,v in data:
            if mode == "delete":
                del db[k]
            else:
                db[k] = v
        require(m["rows"] == len(db), m)
        scan()
        commits += 1
        return m

    def reject(mode, wire, code):
        prior = head.read_bytes()
        call(mode, wire, code)
        require(prior == head.read_bytes(), "partial batch was published")
        scan()

    call("insert", pack([(key(1),b"a")]), 7)
    change("load", [])
    for op in ("insert","update","delete"):
        reject(op, EMPTY, 2)
        reject(op, pack([(b"x",b""),(b"x",b"")]), 5)
        reject(op, pack([(b"x",b"")])[:-1], 2)
    reject("delete", pack([(b"a",b"v")]), 2)
    reject("update", pack([(b"a",b"v")]), 11)
    reject("delete", pack([(b"a",b"")]), 11)
    reject("insert", pack([(key(i),b"") for i in range(65537)]), 6)
    full_value = bytes(65536)
    reject("insert", pack((key(i),full_value) for i in range(1024)), 6)
    # Grow from an empty tree past both fanout boundaries in a single batch.
    big = [(key(2*i), b"") for i in range(65536,0,-1)]
    m = change("insert", big)
    require(m["levels"] == 3, m)
    m = change("insert", [(key(i),b"mid") for i in (131071, 32767, 1, 2561)])
    require(m["reads"] < 20 and m["leaves"] > 500, m)
    change("delete", [(key(2*i),b"") for i in range(1,65537)])
    change("update", [(key(1),b"x"*65536), (key(32767),b""), (key(131071),b"a"*45000)])
    change("append", [(key(200000),b"more")])
    m = change("delete", [(k,b"") for k in sorted(db, reverse=True)])
    require(m["levels"] == m["leaves"] == m["blocks"] == 1, m)
    # Binary prefixes, largest fields and separation across large-value leaves.
    data = [(b"\xff"*256,b"x"*65536), (b"\0",b""), (b"\0\0",b"hi"),
            (b"a",b"a"*8000), (b"ab",b"b"*8000), (b"abc",b"c")]
    change("insert", data)
    change("update", [(b"ab", b"\0"*65536), (b"abc", b""), (b"\0", b"x")])
    change("delete", [(b"ab",b""), (b"\xff"*256,b"")])
    change("insert", [(b"\xff"*256,b"\xff"), (b"ab", b"")])
    # A touched damaged path must not be published as a successful edit.
    raw = head.read_bytes()
    store = root/("nodes." + raw[4:12].hex())
    with store.open("r+b") as f:
        f.seek(-53,2)
        last = f.read(1)
        f.seek(-53,2)
        f.write(bytes([last[0]^1]))
    for op,k in (("insert",b"b"), ("update",b"a"), ("delete",b"a")):
        call(op, pack([(k,b"")]), 2)
        require(head.read_bytes() == raw, "damaged root replaced")
    with store.open("r+b") as f:
        f.seek(-53,2)
        f.write(last)
    scan()

    change("replace", [(key(2*i), b"z"*512) for i in range(1,31)])
    if not split:
        # First edit of a standalone v1 file, followed by an append and a split.
        old_nodes, = root.glob("nodes.*")
        old_nodes.replace(head)
    m = change("insert", [(key(3),b"i"*512)])
    levels = 1 if split else 2
    require(m["levels"] == levels and m["leaves"] == levels and m["head_bytes"] == 32, m)
    change("append", [(key(1000), b"z"*512)])
    change("delete", [(k,b"") for k in sorted(db)[:-1]])
    change("append", [(key(1001),b"z"*512)])
    change("replace", [(key(i*2), b"z"*512) for i in range(1,10001)])
    if split:
        # Nearby references can grow, shrink and move across branch boundaries.
        adjacent = [(key(96*i), bytes(i)) for i in range(1,201)]
        change("update", adjacent)
        change("delete", [(k,b"") for k,_ in adjacent])
        change("insert", adjacent)
        # Many inserts into a rightmost leaf propagate past the old root.
        extra = [(key(i),b"z") for i in range(20001,45001)]
        change("insert", extra)
        change("delete", [(k,b"") for k,_ in extra])
    # Errors after visiting many earlier leaves must leave the old root intact.
    reject("insert", pack([(key(2*i-1),b"a"*512) for i in range(1,4000)]+[(key(20000),b"")]), 5)
    for op in ("update","delete"):
        reject(op, pack([(key(2*i), b"") for i in range(1,4000)]+[(key(20001),b"")]), 11)

    rng = Random(295)
    for i in range(45):
        mode = ("insert","update","delete")[i%3]
        if mode == "insert":
            keys = rng.sample([key(j) for j in range(24000) if key(j) not in db], 48)
        else:
            keys = rng.sample(sorted(db),48)
        edits = [(k, b"" if mode == "delete" else rng.randbytes(rng.choice([0,1,512,4096,17000])))
                 for k in keys]
        change(mode, edits)
        queries = [(k,k) for k in keys]+[(key(4000),key(4021)),(key(0),key(77))]
        expected = [(k,db[k]) for k in keys if k in db]
        expected += [(k,v) for lo,hi in queries[-2:] for k,v in sorted(db.items()) if lo <= k <= hi]
        require(call("select",pack(queries)).stdout == pack(expected), ("lookup",i))

    # A slow scan pins the old prefix across each type of publication.
    for op in ("insert","update","delete"):
        prior = pack(sorted(db.items()))
        with sp.Popen([exe,"scan"],cwd=root,stdout=sp.PIPE,stderr=sp.PIPE) as reader:
            try:
                prefix = reader.stdout.read(64)
                change(op, [(key(50000), b"" if op == "delete" else op.encode())])
                require(prefix+reader.stdout.read() == prior and reader.wait(timeout=10)==0, op)
            finally:
                if reader.poll() is None:
                    reader.kill()
    if split:
        # Rebuild in each direction without changing a single COPY byte.
        canonical = pack(sorted(db.items()))
        for fmt, mode in ((1,"replace"), (2,"replace-split")):
            sp.run([exe,mode], cwd=root, input=canonical, capture_output=True, check=True, timeout=45)
            nodes, = root.glob("nodes.*")
            with nodes.open("rb") as f:
                f.seek(-48,2)
                require(int.from_bytes(f.read(4),"big") == fmt, "wrong format")
            require(call("scan").stdout == canonical, mode)

        # Mix short and maximum-length keys; changing a leftmost key can
        # also change the width of separators in otherwise untouched spans.
        def variable(i):
            return key(i) + b"v"*(248 if i % 3 else 0)

        change("replace", [(variable(i*2),key(i)) for i in range(1,15001)])
        change("insert", [(variable(i),key(i)) for i in range(1,30000,19*2)])
        change("delete", [(variable(i*2),b"") for i in range(1,15001,48)])
        change("update", [(variable(i*2),b"y") for i in range(5,15001,96)])

        # Verify reference bounds even with a valid leaf checksum.
        change("replace", [(key(1), b"value")])
        path, = root.glob("nodes.*")
        original = path.read_bytes()
        start = int.from_bytes(original[-36:-28],"big")
        ref = start + 16 + 10 + 8
        for pos, size, value in ((ref,8,start), (ref,8,2**64-1), (ref+8,4,65537)):
            bad = bytearray(original)
            bad[pos:pos+size] = value.to_bytes(size,"big")
            bad[-56:-52] = zlib.crc32(bad[start:-56]).to_bytes(4,"big")
            path.write_bytes(bad)
            call("scan", expected=2)
            call("select", pack([(key(1),key(1))]), 2)
        path.write_bytes(original)
        scan()
    print(exe.parent.name, "split" if split else "inline", commits, "commits, full scans, 45 randomized batches, pinned readers OK")


if __name__ == "__main__":
    for profile in ("debug","release"):
        for split in (False, True):
            with TemporaryDirectory() as d:
                check(ROOT/"out"/profile/"kv-bulk", Path(d), split)
