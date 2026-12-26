"""Independent extent audit, reader lifetimes and recovery for load-reuse."""
import json
from pathlib import Path
from random import Random
import subprocess as sp
from tempfile import TemporaryDirectory
import zlib

from tools.build.build import ROOT
from tests.integration.check_bulk import pack, require


def key(i):
    return i.to_bytes(8, "big")


def audit(root, expected, *, head=None):
    """Every committed byte belongs to exactly one live extent or free interval."""
    if head is None:
        head = (root/"tree.nxb").read_bytes()
    number = lambda b: int.from_bytes(b, "big")
    prefix = 92 if head[:4]==b"NXH3" else 84
    require(head[:4] in (b"NXH2",b"NXH3") and len(head)>=prefix and
            (len(head)-prefix)%16 == 0, "header")
    require(number(head[28:32]) == zlib.crc32(head[:28]+head[32:]), "free map CRC")
    size = number(head[12:20])
    require(number(head[20:28])^size == (1<<64)-1, "size guard")
    tree = root/("nodes."+head[4:12].hex())
    require(tree.stat().st_size >= size, "short data")
    data = tree.read_bytes()[:size]
    live, free, got = [], [], []

    def check_crc(buf):
        require(zlib.crc32(buf[:-4]) == number(buf[-4:]), "extent CRC")

    def visit(h, pos, length):
        buf = data[pos:pos+length]
        check_crc(buf)
        require(buf[:4] == b"NXP1" and number(buf[4:8]) == h, "level")
        n, end = number(buf[8:12]),number(buf[12:16])
        require(n <= 128 and end+n*4+4 == length, "offsets")
        live.append((pos, pos+((length+255)//256)*256))
        first = None
        for i in range(n):
            at = number(buf[end+i*4:end+i*4+4])
            if not h:
                require(buf[at:at+2] == b"\0\2", "tuple")
                at += 2
            k = number(buf[at:at+4])
            name = buf[at+4:at+4+k]
            if not i:
                first = name
            ref = at+4+k
            if not h:
                require(number(buf[ref:ref+4])==12, "extent width")
                ref += 4
            p, size = number(buf[ref:ref+8]), number(buf[ref+8:ref+12])
            if h:
                require(visit(h-1,p,size) == name,"separator")
            else:
                val = data[p:p+size+4]
                check_crc(val)
                live.append((p,p+size+4))
                got.append((name,val[:-4]))
        return first

    footer = head[32:84]
    check_crc(footer)
    require(number(footer[4:8]) == 3 and number(footer[24:32]) == len(expected),"version and rows")
    visit(number(footer[8:12]),number(footer[16:24]),number(footer[12:16]))
    require(got == sorted(expected.items()), "independent scan")
    for i in range(prefix,len(head),16):
        pos, length = number(head[i:i+8]), number(head[i+8:i+16])
        require(not free or free[-1][1]<pos,"unmerged ranges")
        free.append((pos,pos+length))
    stop = 0
    for a,b in sorted(live+free):
        require(a==stop and b>a, ("overlap or leak",stop,a,b))
        stop = b
    require(stop == size,"tail leak")
    return sum(b-a for a,b in free)


def check(exe, root):
    head = root/"tree.nxb"
    model = {}
    def invoke(op, rows=(), code=0):
        p = sp.run([exe,op],cwd=root,input=pack(rows),capture_output=True,timeout=45)
        require(p.returncode == code,(op,code,p.returncode,p.stderr[:256]))
        return p

    def apply(op, rows):
        m = json.loads(invoke(op,rows).stderr)
        if op == "delete":
            for k,v in rows:
                del model[k]
        else:
            model.update(rows)
        require(m["rows"] == len(model),m)
        require(invoke("scan").stdout == pack(sorted(model.items())),"full scan")
        require(audit(root,model) == m["free_bytes"], "free byte counter")
        return m

    apply("load-reuse",[])
    apply("append",[(key(2*i),bytes([i%251])*250) for i in range(1,4001)])
    rng = Random(298)
    reused = 0
    for i in range(36):
        op = ("insert","update","delete")[i%3]
        pool = sorted(model) if op != "insert" else [key(j) for j in range(10000) if key(j) not in model]
        keys = rng.sample(pool, (1,5,40,900)[i%4])
        rows = [(k,b"" if op=="delete" else rng.randbytes(rng.choice((0,1,11,12,13,255,512,2049)))) for k in keys]
        reused += apply(op,rows)["reused"]
    require(reused>0, "no bytes reused")
    prior = pack(sorted(model.items()))
    with sp.Popen([exe,"scan"],cwd=root,stdout=sp.PIPE,stderr=sp.PIPE) as reader:
        try:
            prefix = reader.stdout.read(32)
            for j in range(3):
                m = apply("update",[(k,bytes([j])*256) for k in sorted(model)[:2000]])
                require(m["pinned"] and not m["reused"],"reader lost protection")
            require(prefix+reader.stdout.read()==prior and reader.wait(timeout=10)==0,"old generation")
        finally:
            if reader.poll() is None:
                reader.kill()
    m = apply("update",[(k,b"z"*256) for k in sorted(model)[:2000]])
    require(not m["pinned"] and m["reused"]>0,"reuse did not resume")

    # Reuse holes, then fail on the last key; the published map remains exact.
    old = head.read_bytes()
    for op,code in (("update",11),("delete",11),("insert",5)):
        if op == "insert":
            rows = [(key(j),b"i"*256) for j in range(10000) if key(j) not in model][:1500]
            rows.append((max(model),b"conflict"))
        else:
            rows = [(k,b"" if op=="delete" else b"u"*256) for k in sorted(model)[:1500]+[key(20001)]]
        invoke(op,rows,code)
        require(head.read_bytes()==old, "published failed input")
        audit(root,model)
    # An invalid head may never authorize an overwrite.
    require(len(old)>84,"missing free map")
    for bad in (old[:-1],old[:-1]+bytes([old[-1]^1])):
        head.write_bytes(bad)
        invoke("scan",code=2)
        invoke("update",[(min(model),b"a")],2)
    bad = bytearray(old)
    bad[84:92] = old[12:20]
    bad[28:32] = zlib.crc32(bad[:28]+bad[32:]).to_bytes(4,"big")
    head.write_bytes(bad)
    invoke("update",[(min(model),b"b")],2)
    head.write_bytes(old)
    audit(root,model)
    apply("delete",[(k,b"") for k in sorted(model)])
    apply("insert",[(b"a",b"x"*65536),(b"a\0",b"")])
    apply("append",[(b"\xff"*256,b"done")])
    for mode in ("replace","replace-split","replace-reuse"):
        invoke(mode,sorted(model.items()))
        require(invoke("scan").stdout == pack(sorted(model.items())),mode)
    audit(root,model)
    print(exe.parent.name,"reuse audit, 36 random changes, 3 pinned edits, rollback and format changes OK")

    # Long keys reach four levels with a small fixture. Check every byte,
    # including slack returned from partially filled 64 KiB branch groups.
    keys = [i.to_bytes(256, "big") for i in range(168000)]
    model.clear()
    m = apply("replace-reuse", [(k,b"") for k in keys])
    require(m["levels"] == 4, "fixture did not reach the grouping path")
    for i in range(4):
        m = apply("update", [(k,bytes([i])*12) for k in keys[i::197]])
        require(m["slack"] > 0, "expected unused tail in branch group")
    require(m["reused"] > 0, "no reuse in four-level tree")
    print(exe.parent.name,"four-level tree, 256-byte keys, repeated grouped writes OK")


if __name__=="__main__":
    for build in ("debug","release"):
        with TemporaryDirectory() as tmp:
            check(ROOT/"out"/build/"kv-bulk",Path(tmp))
