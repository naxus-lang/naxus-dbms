"""Exercise real directory contention and controlled storage changes in temporary fixtures."""
from pathlib import Path
import json
import os
import select
import shutil
import signal
import subprocess as sp
import sys
import zlib
from tempfile import TemporaryDirectory

from tests.concurrency.check_transactions import transaction
from tests.integration.check_bulk import pack
from tests.embedded.head import manifest
from tests.regression.check_reuse import audit
from tools.build.embedded import ROOT, build


BULK = ROOT/"out/release/kv-bulk"
BEFORE = {b"\0": b"\x08"}
AFTER = {b"\0": b"*", b"\xff": b""}


def verify(db, expected, seq):
    audit(db, expected, head=manifest(db))
    assert all(not (db/"wal.d"/log).stat().st_size for log in ("a", "b"))
    scan = sp.run([BULK, "tx-view"], cwd=db, input=b"\x03",
                  capture_output=True, check=True, timeout=10)
    assert scan.stdout == pack(sorted(expected.items()))
    ready, = [v for v in map(json.loads, scan.stderr.splitlines()) if "ready" in v]
    assert (ready["seq"], ready["replayed"]) == (seq, 0), ready


def snapshot(db):
    return {p.relative_to(db): p.read_bytes() for p in db.rglob("*") if p.is_file()}


def run(exe, root, case):
    sp.run([exe], cwd=root, env=dict(os.environ, KV_CASE=case), stdin=sp.DEVNULL,
           check=True, timeout=10)


def wait(p, phase):
    assert select.select([p.stdout], [], [], 10)[0], phase
    value = p.stdout.readline()
    assert value == f"{phase}\n".encode(), (phase, value, p.poll())


def advance(p):
    p.stdin.write(b"K")
    p.stdin.flush()


def check(exe, case):
    with TemporaryDirectory(dir=exe.parent) as tmp:
        root = Path(tmp)
        db = root/"store"
        mode = "fault" if case == "fault_bulk" else case
        with sp.Popen([exe], cwd=root, env=dict(os.environ, KV_CASE=mode),
                      stdin=sp.PIPE, stdout=sp.PIPE) as p:
            try:
                wait(p, 1)
                before = snapshot(db)
                advance(p)
                wait(p, 2)
                assert snapshot(db) == before
                run(exe, root, "busy")
                locked = sp.run([BULK, "tx-view"], cwd=db, input=b"\x03",
                                capture_output=True, timeout=10)
                assert locked.returncode == 9, locked
                assert snapshot(db) == before
                verify(root/"other", BEFORE, 1)
                if case == "stale":
                    # Test-only replacement with a valid tree at the same
                    # sequence but a different storage token.
                    donor = root/"other"
                    node, = donor.glob("nodes.*")
                    shutil.copy2(node, db/node.name)
                    shutil.copy2(donor/"tree.nxb", db/"tree.nxb")
                    replaced = snapshot(db)
                    advance(p)
                elif case == "seq":
                    # Same tree and token, different checksum-valid generation.
                    head = bytearray(before[Path("tree.nxb")])
                    assert head[:4] == b"NXH3" and int.from_bytes(head[84:92], "big")==1
                    head[84:92] = (2).to_bytes(8,"big")
                    head[28:32] = zlib.crc32(head[:28]+head[32:]).to_bytes(4,"big")
                    (db/"tree.nxb").write_bytes(head)
                    replaced = snapshot(db)
                    advance(p)
                elif case in ("io", "read_io"):
                    (db/"wal.d/a").rename(db/"held")
                    advance(p)
                elif case == "kill_pending":
                    p.kill()
                else:
                    advance(p)
                    if case == "kill_log":
                        wait(p, 5)
                        p.kill()
                    elif case == "normal":
                        wait(p, 4)
                        committed = snapshot(db)
                        advance(p)
                status = p.wait(timeout=30)
                assert status == (-signal.SIGKILL if case.startswith("kill") else 0), (case, status)
            finally:
                if p.poll() is None:
                    p.kill()
        if case in ("stale", "seq"):
            assert snapshot(db) == replaced
        if case in ("io", "read_io"):
            (db/"held").rename(db/"wal.d/a")
            assert snapshot(db) == before
        if case in ("kill_pending", "stale", "seq", "io", "read_io"):
            if case == "kill_pending":
                assert snapshot(db) == before
            run(exe, root, "after_cancel")
            verify(db, BEFORE, 2 if case=="seq" else 1)
        else:
            if case == "normal":
                # The group is visible before close, the old head is still
                # published. Close must drain, not append or replay it.
                assert committed[Path("tree.nxb")] == before[Path("tree.nxb")]
                assert sum(bool(committed[Path("wal.d")/n]) for n in ("a","b")) == 1
                verify(root/"repeated", BEFORE, 1)
                verify(root/"batch", {bytes([i]): b"\x08" for i in range(64)}, 1)
            else:
                log, = [path.read_bytes() for path in (db/"wal.d").iterdir() if path.stat().st_size]
                assert log[:4] == b"NWR5"
                assert len(log) == 48+int.from_bytes(log[32:36], "big")
                # Compare every byte against the pre-existing transaction
                # client, skipping its two version words and block length.
                body = transaction((0,0), (7, [(b"\0", b"*")]), (6, [(b"\1", b"\x08")]),
                                   (8, [(b"\1", b"")]), (6, [(b"\xff", b"")]))[20:]
                assert log[48:] == body
                assert int.from_bytes(log[16:24], "big") == 1
                assert int.from_bytes(log[24:32], "big") == 2
                assert (db/"tree.nxb").read_bytes() == before[Path("tree.nxb")]
            if case == "fault_bulk":
                # Let the old standalone tool, not the embedded app, redo
                # this group. The next two opens must find no pending work.
                replay = sp.run([BULK, "tx-view"], cwd=db, input=b"\x03",
                                check=True, capture_output=True, timeout=10)
                assert replay.stdout == pack(sorted(AFTER.items()))
                info, = [v for v in map(json.loads, replay.stderr.splitlines()) if "ready" in v]
                assert info["replayed"] == 1 and info["seq"] == 2, info
            for _ in range(2):
                run(exe, root, "recover")
                verify(db, AFTER, 2)
        print(case, "OK", flush=True)


def main(sdk):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        exe = Path(tmp)/"tx-app"
        for faults, cases in [(False, ("normal","kill_pending","stale","seq","io","read_io")),
                              (True, ("fault","fault_bulk","kill_log"))]:
            build(sdk, ROOT/"tests/embedded_tx", exe, faults)
            for case in cases:
                check(exe, case)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
