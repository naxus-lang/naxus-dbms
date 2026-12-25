"""Process-level contract tests on the actual multilevel elastic WAL tree."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.build import ROOT, build
from tests.integration.check_bulk import pack, require
from tests.regression.check_reuse import audit, key


def block(data):
    return struct.pack(">I", len(data)) + data


def transaction(version, *ops):
    body = struct.pack(">I", len(ops))
    for op, rows in ops:
        body += bytes([op]) + block(pack(rows))
    return struct.pack(">QQ", *version) + block(body)


def verify(exe, root, faults):
    model = {key(i*2): b"x" for i in range(20000)}
    a, b, c = key(0), key(1), key(39998)

    def run(cmd, data=b"", code=0, kill=None):
        env = dict(os.environ)
        if kill:
            env["NX_BULK_KILL"] = kill
            code = -signal.SIGKILL
        p = sp.run([exe,cmd], input=data, cwd=root, env=env, capture_output=True, timeout=30)
        require(p.returncode==code, (cmd, code, p.returncode, p.stderr[-900:]))
        return p

    def ready(stream):
        for line in stream:
            info = json.loads(line)
            if "ready" in info:
                return info["token"], info["seq"]
        raise AssertionError("missing ready")

    def view(expected):
        p = run("tx-view", b"\x03")
        require(p.stdout==pack(sorted(expected.items())), "view scan")
        return ready(p.stderr.splitlines())

    def start(stack, cmd):
        p = stack.enter_context(sp.Popen([exe,cmd], stdin=sp.PIPE, stdout=sp.PIPE,
                                         stderr=sp.PIPE, cwd=root))
        stack.callback(p.kill)
        return p, ready(p.stderr)

    def read(p, queries, rows):
        p.stdin.write(b"\x04"+block(pack(queries)))
        p.stdin.flush()
        expected = pack(rows)
        require(p.stdout.read(len(expected))==expected, "pinned query")
        require(json.loads(p.stderr.readline())["rows"]==len(rows), "row count")

    def finish(p, data, code=0, expected=b""):
        out, err = p.communicate(data, timeout=30)
        require(p.returncode==code and out==expected, (code,p.returncode,err[-700:]))

    run("load-reuse",pack(sorted(model.items())))
    # Enter from a service with a durable but uncheckpointed ordinary update.
    (root/"batch").write_bytes(pack([(a,b"old")]))
    run("wal-elastic", b"\x07")
    model[a] = b"old"
    v = view(model)
    require(v[1]==1, v)
    add = (6,[(b,b"new")])
    update = (7,[(b,b"changed"),(a,b"first")])
    delete = (8,[(c,b"")])
    good = transaction(v,add,update,delete)
    for data, code in ((transaction(v,add,add),5),(transaction(v,add,(8,[(key(3),b"")])),11),
                       (good[:-1],2),(good+b"!",2),(transaction(v),2),
                       (transaction((v[0]^1,v[1]),add),10)):
        run("tx-apply",data,code)
        require(view(model)==v,"partial commit")
    with ExitStack() as stack:
        old, version = start(stack,"tx-view")
        require(version==v,"base")
        old_rows = pack(sorted(model.items()))
        read(old,[(a,b),(c,c)],[(a,b"old"),(c,b"x")])
        first, v1 = start(stack,"tx-commit")
        second, v2 = start(stack,"tx-commit")
        require(v1==v2==v,"shared base")
        finish(first,good)
        finish(second,transaction(v,(7,[(c,b"lost")])),10)
        run("tx-apply",good,10)
        model.update(update[1])
        del model[c]
        mid, version = start(stack,"tx-view")
        require(version==(v[0],2),version)
        mid_rows = pack(sorted(model.items()))

        def cas(k, old, new, code=0, dest=None):
            run("tx-replace-if",block(pack([(k,old)]))+block(pack([(dest or k,new)])),code)
            if not code:
                model[k] = new

        cas(c,b"x",b"no",4)
        cas(a,b"first",b"no",2,b)
        cas(a,b"firs",b"no",10)
        large = bytes(range(256))*256
        cas(a,b"first",large)
        cas(a,large[:-1]+b"!",b"bad",10)
        cas(a,large,b"")
        cas(a,b"",b"first")
        run("tx-commit",transaction(version,delete),10)
        cas(a,b"first",b"last")
        run("wal-elastic",code=9)
        read(old,[(a,b),(c,c)],[(a,b"old"),(c,b"x")])
        read(mid,[(a,b)],[(a,b"first"),(b,b"changed")])
        finish(mid,b"\x03",expected=mid_rows)
        finish(old,b"\x03",expected=old_rows)
    v = view(model)
    require(v[1]==6, v)
    run("tx-apply",transaction(v,(8,[(b,b"")]),add))
    model[b] = b"new"
    audit(root,model)
    require(run("wal-elastic",b"\x03").stdout==pack(sorted(model.items())),"service restart")
    v = view(model)
    with ExitStack() as stack:
        owner, _ = start(stack,"tx-apply")
        run("tx-commit",transaction(v,add),9)
        finish(owner,transaction(v,add),5)
    # Reject malformed and excessive frames without logging even the first edit.
    run("tx-apply",transaction(v,update,(3,[(a,b"")])),2)
    run("tx-apply",transaction(v,*([update]*65)),2)
    require(view(model)==v,"invalid transaction published")
    if not faults:
        return
    for i, point in enumerate(("tx-staged","wal-half","wal-sync","wal-written","wal-data",
                               "head","ready","renamed","published","wal-reset")):
        v = view(model)
        writes = [(a,bytes([i])*100),(b,bytes([i]))]
        data = transaction(v,(8,[(b,b"")]),add,(7,writes))
        with ExitStack() as stack:
            reader, _ = start(stack,"tx-view")
            run("tx-commit",data,kill=point)
            read(reader,[(a,b)],[(a,model[a]),(b,model[b])])
            finish(reader,b"")
        applied = point not in ("tx-staged","wal-half")
        if applied:
            model.update(writes)
        if i%2==0:
            require(run("wal-elastic",b"\x03").stdout==pack(sorted(model.items())),point)
        require(view(model)==(v[0],v[1]+applied),point)
        audit(root,model)
    v = view(model)
    # An optimistic candidate must also notice a synced, unpublished log.
    with ExitStack() as stack:
        candidate, _ = start(stack,"tx-commit")
        run("tx-apply",transaction(v,(7,[(b,b"winner")])),kill="wal-sync")
        finish(candidate,transaction(v,update),10)
    model[b] = b"winner"
    v = view(model)
    run("tx-apply",transaction(v,(7,[(b,b"crc")])),kill="wal-sync")
    log, = [p for p in (root/"wal.d").iterdir() if p.stat().st_size]
    saved = log.read_bytes()
    log.write_bytes(saved[:-1]+bytes([saved[-1]^1]))
    run("tx-view",code=2)
    log.write_bytes(saved)
    model[b] = b"crc"
    require(view(model)==(v[0],v[1]+1),"CRC recovery")
    audit(root,model)


def main():
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        if sys.platform=="darwin":
            shutil.copyfile(ROOT/"naxus.toml", project/"naxus.toml")
            shutil.copytree(ROOT/"src",project/"src")
            build(ROOT/".work/sdk",project=project,faults=True)
            faults = project/"out"
        else:
            faults = ROOT/"out/faults"
        for profile in ("debug","release"):
            for path in (ROOT/"out",faults):
                with TemporaryDirectory() as db:
                    verify(path/profile/"kv-bulk",Path(db),path==faults)
            print(profile,"transactions, snapshots, contention, 12 kills, CRC and extent audit OK")


if __name__=="__main__":
    main()
