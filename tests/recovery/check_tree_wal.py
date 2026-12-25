"""Crash, corruption and differential checks of the persistent multilevel index."""
import json
import os
from pathlib import Path
import shutil
import signal
import select
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.build import ROOT, build
from tests.integration.check_bulk import pack, require
from tests.regression.check_reuse import audit

KILLS = ("wal-chunk","wal-half", "wal-sync", "wal-written", "wal-data", "head", "ready",
         "renamed", "published", "wal-reset")


def key(i):
    return i.to_bytes(8,"big")


def verify(exe, root, managed):
    service = ("wal","wal-reuse","wal-compact","wal-elastic")[managed]
    model = {key(i*2): b"x" for i in range(20000)}
    def run(commands, code=0, rows=None, kill=None, command=service):
        if rows is not None:
            (root/"batch").write_bytes(pack(rows))
        env = dict(os.environ,NX_WAL_CHUNK_KIB="1")
        env.pop("NX_BULK_HOLD",None)
        env.pop("NX_BULK_KILL",None)
        if kill:
            env["NX_BULK_KILL"] = kill
            code = -signal.SIGKILL
        p = sp.run([exe,command], input=bytes(commands), cwd=root, env=env,
                   capture_output=True, timeout=30)
        require(p.returncode == code, (commands, code, p.returncode, p.stderr[:500]))
        return p
    def scan(cmd=(3,)):
        p = run(cmd)
        require(p.stdout == pack(sorted(model.items())), ("scan", cmd))
        if managed and 9 in cmd:
            audit(root,model)
        return [json.loads(s) for s in p.stderr.splitlines() if b'"mode":3,' in s][0]

    # Each WAL dialect is bound to its own starting layout.
    for cmd in ("load","replace-split" if managed else "replace-reuse"):
        run(pack([]),command=cmd)
        run([],2)
        require(not (root/"wal.d").exists(), "unsupported tree converted")
    run(pack(sorted(model.items())), command="replace-reuse" if managed else "replace-split")
    require(scan()["levels"] == 3, "height")
    for command in ("update","replace","scan","select","append"):
        run([], 9, command=command)
    for i, point in enumerate(KILLS+(("wal-map-chunk",) if managed else ())):
        rows = [(key(i*2+1), b"y"*512)]
        run([6,9], rows=rows, kill=point)
        if point != "wal-half":
            model.update(rows)
        scan()
        scan([9,3])
    if managed:
        # Force a head larger than 1 KiB, crash after the first piece,
        # then replay a WAL that allocates from an existing free map.
        edits = [(key(i*2), b"u"*23) for i in range(0,20000,83)]
        run([7,9], rows=edits, kill="wal-map-chunk")
        model.update(edits)
        scan([9,3])
        require((root/"tree.nxb").stat().st_size>1024,"short map")
    for code, mode, rows in [(5,6,[(key(1),b""),(key(2),b"x")]),
                             (11,7,[(key(0),b"x"),(key(50001),b"y")]),
                             (11,8,[(key(0),b""),(key(50001),b"")])]:
        run([mode], code, rows)
        scan()
    if managed==3:
        # Stop the first worker indefinitely. A fixed 32 MiB boundary
        # would block the next group of edits before we can kill the process.
        with sp.Popen([exe,service],cwd=root,stdin=sp.PIPE,stderr=sp.PIPE,stdout=sp.DEVNULL,
                      env=dict(os.environ,NX_BULK_HOLD="1")) as p:
            try:
                require("ready" in json.loads(p.stderr.readline()),"startup")
                deferred = 0
                for turn in range(55):
                    changes = [(key(i*2),bytes([turn])) for i in range(0,20000,31)]
                    (root/"batch").write_bytes(pack(changes))
                    p.stdin.write(bytes([7]))
                    p.stdin.flush()
                    require(select.select([p.stderr],[],[],5)[0],"blocked at soft limit")
                    m = json.loads(p.stderr.readline())
                    require(m["mode"]==7 and not m["join_ns"],m)
                    deferred += m["deferred"]
                    model.update(changes)
                require(deferred>1,"no deferred cuts")
            finally:
                p.kill()
        run([],2,command="wal-compact")
        scan([9,3])
        scan()
    # The second acknowledged transaction depends on a still-frozen root.
    (root/"batch").write_bytes(pack([(key(100),b"first")]))
    with sp.Popen([exe,service],cwd=root,stdin=sp.PIPE,stderr=sp.PIPE,stdout=sp.DEVNULL,
                  env=dict(os.environ,NX_BULK_HOLD="1")) as p:
        try:
            require("ready" in json.loads(p.stderr.readline()), "startup")
            run([],9)
            for value in (b"first",b"second"):
                (root/"batch").write_bytes(pack([(key(100),value)]))
                p.stdin.write(bytes([7]))
                p.stdin.flush()
                require(json.loads(p.stderr.readline())["mode"]==7, "ack")
        finally:
            p.kill()
    model[key(100)] = b"second"
    scan()
    scan([9,3])
    selection = run([4], rows=[(key(100),key(500))])
    require(selection.stdout == pack(sorted((k,v) for k,v in model.items()
                                             if key(100)<=k<=key(500))), "range")
    run([8],rows=[(key(2),b""),(key(100),b"")])
    del model[key(2)], model[key(100)]
    scan()
    log = next(x for x in (root/"wal.d").iterdir() if x.stat().st_size)
    saved = log.read_bytes()
    for pos in (0,32,47,49,-1):
        damaged = bytearray(saved)
        damaged[pos] ^= 1
        log.write_bytes(damaged)
        run([],2)
    # Loss of a later record must preserve earlier complete transactions.
    log.write_bytes(saved + b"NWL")
    scan()
    require(log.read_bytes()==saved,"torn header")
    run([7],rows=[(key(400),b"z"*65536)])
    model[key(400)] = b"z"*65536
    scan()
    second = log.read_bytes()[len(saved):]
    require(second[:4]==(b"NWL1",b"NWR3",b"NWR4",b"NWR5")[managed],"second record")
    for corrupted in (second, saved+saved, second+saved):
        log.write_bytes(corrupted)
        run([],2)
    log.write_bytes(saved+second)
    scan([9,3])
    scan()


def main(sdk):
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml",project/"naxus.toml")
        shutil.copytree(ROOT/"src",project/"src")
        build(sdk, project=project, faults=True)
        for profile in ("debug","release"):
            for managed in range(4):
                with TemporaryDirectory(dir=project) as path:
                    verify(project/"out"/profile/"kv-bulk", Path(path),managed)
            print(profile, "WAL kill x46, two-segment loss of process, conflicts, CRC, range, scans OK")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
