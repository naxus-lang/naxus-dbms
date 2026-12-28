"""Run the independent app, then verify its exact contents with kv-bulk."""
from pathlib import Path
import json
import re
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.integration.check_bulk import pack
from tests.embedded.head import manifest
from tests.regression.check_reuse import audit
from tools.build.embedded import ROOT, build


def range_fixtures(root):
    # Only synthetic fixtures: construct trees through the independent bulk
    # writer so the limits are exercised without relying on embedded inserts.
    for name, extra in (("exact",0), ("over",1), ("damaged",0), ("limit-first",0)):
        db = root/name
        db.mkdir(mode=0o700)
        rows = [(bytes([i]), bytes([i])*65536) for i in range(15)]
        if name == "limit-first":
            # The 16th tuple alone crosses the limit, before the COPY trailer.
            assert len(pack(rows)) <= 1<<20
            rows.append((b"\x0f", b"Z"*65536))
            assert len(pack(rows))-2 > 1<<20
            rows.append((b"\x10", b"crc"+bytes(65533)))
        else:
            rows.append((b"\x0f", b"Z"*(65536-197+extra)))
        body = pack(rows)
        if name != "limit-first":
            assert len(body) == (1<<20)+extra
        sp.run([ROOT/"out/release/kv-bulk", "load-reuse"], cwd=db, input=body,
               check=True, capture_output=True, timeout=15)
        marker = db/"KV_FORMAT"
        marker.write_bytes(b"NXKV1")
        marker.chmod(0o600)
        if name == "limit-first":
            head = (db/"tree.nxb").read_bytes()
            audit(db, dict(rows), head=head)
            assert int.from_bytes(head[40:44],"big") == 0  # root is the only leaf
            nodes, = db.glob("nodes.*")
            raw = nodes.read_bytes()
            crc = raw.index(rows[-1][1]) + len(rows[-1][1])
            with nodes.open("r+b") as f:
                f.seek(crc)
                f.write(bytes([raw[crc] ^ 1]))
        elif name == "damaged":
            nodes, = db.glob("nodes.*")
            raw = nodes.read_bytes()
            offset = raw.index(rows[-1][1])
            with nodes.open("r+b") as f:
                f.seek(offset)
                f.write(b"X")


def check(sdk, faults):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        root = Path(tmp)
        exe = root/"app"
        build(sdk, ROOT/"tests/embedded", exe, faults)
        imports = set(sp.check_output(["nm", "-u", exe], text=True).split())
        forbidden = {"_fork", "_vfork", "_posix_spawn", "_socket", "_socketpair",
                     "_chdir", "_fchdir", "_dup2", "_atexit", "_exit", "__exit",
                     "_pthread_create", "_connect", "_listen"}
        assert not imports & forbidden, imports & forbidden
        range_fixtures(root)
        foreign = root/"foreign"
        foreign.mkdir(mode=0o700)
        (foreign/"SQL_FORMAT").write_bytes(b"foreign")
        (root/"alias").symlink_to("a")
        result = sp.run([exe], cwd=root, input=b"K", capture_output=True, timeout=30)
        assert result.returncode == 0 and not result.stderr, result
        assert re.fullmatch(rb"fds=\d+ threads=\d+ heap_delta=-?\d+\n", result.stdout), result
        assert list(foreign.iterdir()) == [foreign/"SQL_FORMAT"]
        assert (foreign/"SQL_FORMAT").read_bytes() == b"foreign"
        for name in ("a", "試験", "many", "small", "changes", "edge"):
            db = root/name
            assert (db/"KV_FORMAT").read_bytes() == b"NXKV1"
            assert not list(db.glob(".bulk.*"))
            assert all(not (db/"wal.d"/log).stat().st_size for log in ("a","b"))
            rows = [(b"\xff\0", b"" if name=="試験" else b"\0\t")]
            if name=="試験" or faults:
                rows.insert(0, (b"\t\n", b"\0\t"))
            sequence = len(rows)
            if name=="edge":
                rows, sequence = [(bytes(255)+b"\xff", bytes(65535)+b"\xc7")], 1
            if name=="changes":
                rows, sequence = [], 3
            if name=="small":
                rows, sequence = [], 5
            if name=="many":
                assert int.from_bytes(manifest(db)[40:44],"big")>0
                rows = [(bytes([1,i]), b"\xff") for i in range(1,256,2)]
                sequence = 512
            audit(db, dict(rows), head=manifest(db))
            scan = sp.run([ROOT/"out/release/kv-bulk", "tx-view"], cwd=db, input=b"\x03",
                          capture_output=True, check=True, timeout=15)
            assert scan.stdout == pack(rows), scan.stdout
            info, = [item for item in map(json.loads, scan.stderr.splitlines()) if "ready" in item]
            assert info["seq"] == sequence and info["replayed"] == 0, info
        print("interrupted" if faults else "normal", result.stdout.decode().strip(), "compatible")


def restart(sdk):
    # This app has no instrumentation. Cross process boundaries and import
    # an outstanding ordinary record written by the existing standalone tool.
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        root = Path(tmp)
        exe = root/"demo"
        build(sdk, ROOT/"examples/embedded", exe)
        db = root/"example.kv"
        for attempt, expected in enumerate((b"10\n0\n42\n", b"10\n0\n42\n", b"0\n200\n")):
            if attempt == 2:
                (db/"batch").write_bytes(pack([(b"\0\xff", b"\0\xc8")]))
                sp.run([ROOT/"out/release/kv-bulk", "wal-elastic"], cwd=db, input=b"\x07",
                       capture_output=True, check=True, timeout=15)
                assert any(f.stat().st_size for f in (db/"wal.d").iterdir())
            run = sp.run([exe], cwd=root, capture_output=True, check=True, timeout=15)
            assert run.stdout == expected and not run.stderr, run
        assert all(not f.stat().st_size for f in (db/"wal.d").iterdir())
        print("standalone reopen and ordinary NWR5 redo OK")


if __name__ == "__main__":
    restart(Path(sys.argv[1]))
    for injected in (False, True):
        check(Path(sys.argv[1]), injected)
