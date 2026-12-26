"""Stop a real consumer with one or two WAL epochs and verify its replay."""
from pathlib import Path
import os
import select
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.head import slots
from tests.embedded.check_transactions import BULK, snapshot, verify
from tools.build.embedded import ROOT, build


def env(root, count=0, wide=False, failure=0, point="", after=0):
    return dict(os.environ, TMPDIR=str(root), KV_COUNT=str(count), KV_WIDE=str(int(wide)),
                KV_FAIL=str(failure), KV_STOP=point, KV_AFTER=str(after))


def run(app, root, **kw):
    p = sp.run([app], cwd=root, env=env(root, **kw), capture_output=True, timeout=20)
    assert p.returncode == 0 and not p.stderr, (kw, p)
    if kw.get("failure") in (1, 2):
        return
    tag, opened, closed = p.stdout.split()
    assert tag == b"ns"
    return int(opened), int(closed)


def kill(app, root, point, after=0, count=400, wide=False):
    with sp.Popen([app], cwd=root, env=env(root, count, wide, point=point, after=after),
                  stdin=sp.PIPE, stdout=sp.PIPE) as p:
        try:
            assert select.select([p.stdout], [], [], 20)[0], point
            msg = p.stdout.readline().split()
            assert len(msg) == 2 and msg[0] == point.encode(), (point, msg, p.poll())
            accepted = int(msg[1])
            assert accepted >= after
        finally:
            if p.poll() is None:
                p.kill()
            assert p.wait(timeout=10) == -signal.SIGKILL
    return accepted


def expected(n, wide):
    tail = bytes(65535 if wide else 0)
    return {bytes([i % 128]):bytes([i % 251])+tail for i in range(n)}


def check(app, root, point, after, wide=False, again=False):
    db = root/"store"
    run(app, root)
    n = kill(app, root, point, after, 150 if wide else 400, wide)
    if point == "wal-sync":
        n += 1  # operation admitted, acknowledgement not delivered
    logs = [(db/"wal.d"/name).stat().st_size for name in ("a","b")]
    if point == "kv-slice" or (point == "accepted" and after == 131):
        assert min(logs) > 0
    if again:
        paired = (db/"tree.nxb").read_bytes()[:4] == b"NXK1"
        kill(app, root, "kv-written" if paired else "ready", count=0)
    for trial in range(2):
        opened, _ = run(app, root)
        verify(db, expected(n, wide), n)
        if not trial:
            print(point, "seq", n, "WAL", logs, "wide", wide, "redo ns", opened, flush=True)


def damage(app, root):
    db = root/"store"
    run(app, root)
    assert kill(app, root, "accepted", 131) == 131
    a, b = (db/"wal.d"/"a", db/"wal.d"/"b")
    # An old reader must refuse to reinterpret the continuation as a
    # standalone transaction. Only the uncommitted node suffix can shrink.
    logs = a.read_bytes(), b.read_bytes()
    head = (db/"tree.nxb").read_bytes()
    assert logs[0][:4] == b"NWR5" and logs[1][:4] == b"NWR5"
    assert logs[1][48+int.from_bytes(logs[1][32:36],"big"):][:4] == b"NXK6"
    old = sp.run([BULK, "tx-view"], input=b"\x03", cwd=db, capture_output=True, timeout=10)
    assert old.returncode == 2 and not old.stdout
    assert logs == (a.read_bytes(), b.read_bytes()) and (db/"tree.nxb").read_bytes()==head
    for path, original in zip((a,b), logs):
        for index in (0, 48, len(original)-1):
            damaged = bytearray(original)
            damaged[index] ^= 1
            path.write_bytes(damaged)
            before = snapshot(db)
            run(app, root, failure=1)
            assert snapshot(db) == before
            path.write_bytes(original)
    # A valid older continuation left beyond the new logical end must
    # not be replayed or silently removed as an incomplete last record.
    offset = 48 + int.from_bytes(logs[0][32:36], "big")
    stale = logs[0][offset:]
    assert stale[:4] == b"NXK6" and int.from_bytes(stale[16:24], "big") == 1
    b.write_bytes(logs[1] + stale)
    before = snapshot(db)
    run(app, root, failure=1)
    assert snapshot(db) == before
    b.write_bytes(logs[1])
    a.write_bytes(logs[0][:-1])  # only the youngest may be incomplete
    before = snapshot(db)
    run(app, root, failure=1)
    assert snapshot(db) == before
    a.write_bytes(logs[0])
    run(app, root)
    verify(db, expected(131,False),131)
    print("old reader refusal, two-segment corruption, stale WAL suffix and incomplete predecessor OK")


def failures(app, root, close):
    db = root/"store"
    run(app, root)
    run(app, root, count=20 if close else 256, failure=3 if close else 2)
    logs = [(db/"wal.d"/name).read_bytes() for name in ("a","b")]
    assert (any(logs) if close else all(logs))
    n = 0
    for log in logs:
        while log:
            assert int.from_bytes(log[16:24],"big") == n
            log = log[48+int.from_bytes(log[32:36],"big"):]
            n += 1
    assert (n == 20 if close else 129 < n < 256)
    run(app, root)
    verify(db, expected(n,False),n)
    print("publish failure", "close" if close else "before admission", n, "OK")


def corrupt_slots(app, root):
    db = root/"store"
    run(app, root, count=400)
    path = db/"tree.nxb"
    raw = path.read_bytes()
    assert [seq for seq, _ in slots(raw)] == [384, 400]
    stride = int.from_bytes(raw[12:20], "big")
    for indices in ((4,), (12,), (4096,), (4096+stride+16+28,),
                    (4096+16+40, 4096+stride+16+40)):
        bad = bytearray(raw)
        for i in indices:
            bad[i] ^= 1
        path.write_bytes(bad)
        before = snapshot(db)
        run(app, root, failure=1)
        view = sp.run([BULK, "tx-view"], cwd=db, input=bytes([3]), capture_output=True, timeout=10)
        assert view.returncode == 2 and not view.stdout
        assert snapshot(db) == before
    path.write_bytes(raw)
    # Only the embedded owner can recover an uncommitted node suffix.
    node, = db.glob("nodes.*")
    with node.open("ab") as f:
        f.write(b"suffix")
    before = snapshot(db)
    view = sp.run([BULK, "tx-view"], cwd=db, input=bytes([3]), capture_output=True, timeout=10)
    assert view.returncode == 2 and not view.stdout and snapshot(db) == before
    run(app, root)
    verify(db, expected(400,False),400)
    print("damaged anchor, older, newer and both slots without redo refused OK")


def damaged_redo(app, root):
    db = root/"store"
    run(app, root)
    n = kill(app, root, "kv-half", 257)
    wal = db/"wal.d"/"b"
    original = wal.read_bytes()
    assert int.from_bytes(original[16:24],"big") == 128
    # A single surviving root cannot justify ignoring a gap or a bad segment.
    for data in (b"", original[:-1], original[:-1]+bytes([original[-1] ^ 1])):
        wal.write_bytes(data)
        before = snapshot(db)
        run(app, root, failure=1)
        assert snapshot(db) == before
    wal.write_bytes(original)
    before = snapshot(db)
    view = sp.run([BULK, "tx-view"], cwd=db, input=bytes([3]), capture_output=True, timeout=10)
    assert view.returncode == 2 and not view.stdout and snapshot(db) == before
    run(app, root)
    verify(db, expected(n,False),n)
    print("torn slot requires continuous checked redo OK")


def missing_epoch(app, root):
    db = root/"store"
    run(app, root)
    n = kill(app, root, "accepted", 399)
    path = db/"tree.nxb"
    raw = path.read_bytes()
    assert [seq for seq, _ in slots(raw)] == [384,256]
    # WAL for 385 onward cannot repair loss of the root at 384.
    bad = bytearray(raw)
    bad[4096+16+28] ^= 1
    path.write_bytes(bad)
    before = snapshot(db)
    run(app, root, failure=1)
    assert snapshot(db) == before
    path.write_bytes(raw)
    run(app, root)
    verify(db, expected(n,False),n)
    print("newer WAL cannot cover a missing epoch OK")


def slot_failures(app, root, close):
    db = root/"store"
    run(app, root)
    run(app, root, count=200 if close else 400, failure=3 if close else 2, after=150)
    assert [seq for seq, _ in slots((db/"tree.nxb").read_bytes())] == [128, 200 if close else 256]
    ends = []
    for name in ("a","b"):
        log = (db/"wal.d"/name).read_bytes()
        while log:
            ends.append(int.from_bytes(log[24:32],"big"))
            log = log[48+int.from_bytes(log[32:36],"big"):]
    n = max(ends)
    assert (n == 200 if close else 256 < n < 400) and sorted(ends) == list(range(129,n+1))
    run(app, root)
    verify(db, expected(n,False),n)
    print("slot sync failure", "close" if close else "before admission", n, "OK")


def alternate(app, root):
    path = root/"store"/"tree.nxb"
    with sp.Popen([app], cwd=root, env=env(root, count=400, point="wal-reset"),
                  stdin=sp.PIPE, stdout=sp.PIPE) as p:
        try:
            for i, seqs in enumerate(([128,128], [128,256], [384,256], [384,400])):
                assert select.select([p.stdout], [], [], 20)[0]
                assert p.stdout.readline().split()[0] == b"wal-reset"
                if not i:
                    ino = path.stat().st_ino
                assert path.stat().st_ino == ino
                assert [seq for seq, _ in slots(path.read_bytes())] == seqs
                p.stdin.write(b"K")
                p.stdin.flush()
            assert p.wait(timeout=10) == 0
        finally:
            if p.poll() is None:
                p.kill()
    verify(path.parent, expected(400,False),400)
    print("even-numbered publications alternate on one inode OK")


def head_reuse(app, root):
    p = sp.run([app], cwd=root, env=env(root, count=400, point="head-events"),
               capture_output=True, check=True, timeout=20)
    # 128 installs NXK1, 256 opens it, 384 and close reuse the FD.
    assert p.stdout.split()[:-3] == [
        b"kv-head-open", b"kv-head-reuse", b"fds=5", b"kv-head-reuse", b"fds=0"], p
    verify(root/"store", expected(400,False),400)
    print("one head open and two reuses through close OK")


def head_swap(app, root, point):
    db = root/"store"
    path, held = db/"tree.nxb", root/"held"
    # Pause after the request's file checks, or after syncing the cached FD.
    # Expect status 7 before admitting another change, without fault injection.
    with sp.Popen([app], cwd=root, env=env(root, 500, failure=2, point=point, after=385),
                  stdin=sp.PIPE, stdout=sp.PIPE) as p:
        try:
            assert select.select([p.stdout], [], [], 20)[0]
            tag, done = p.stdout.readline().split()
            assert tag == point.encode() and 385 <= int(done) < 500
            path.rename(held)
            raw = held.read_bytes()
            path.write_bytes(raw)
            path.chmod(0o600)
            before = snapshot(db)
            assert all((db/"wal.d"/name).stat().st_size for name in ("a","b"))
            p.stdin.write(b"K")
            p.stdin.flush()
            assert p.wait(timeout=10) == 0
        finally:
            if p.poll() is None:
                p.kill()
    assert snapshot(db) == before and held.read_bytes() == raw
    run(app, root)
    verify(db, expected(int(done),False),int(done))
    print("replacement refused, both WAL segments retained", point, int(done), "OK")


def reopen_write(app, root):
    db = root/"store"
    run(app, root, count=20, wide=2)
    path = db/"tree.nxb"
    ino = path.stat().st_ino
    before = snapshot(db)
    for name in ("tx-apply","tx-commit"):
        result = sp.run([BULK,name], cwd=db, input=b"", capture_output=True, timeout=10)
        assert result.returncode == 2 and not result.stdout and b"ready" not in result.stderr
        assert snapshot(db) == before
    # A new owner publishing even a single record must keep the paired format.
    run(app, root, count=1)
    assert path.stat().st_ino == ino
    assert [seq for seq, _ in slots(path.read_bytes())] == [20,21]
    rows = {i.to_bytes(2,"big"): b"*" for i in range(20)}
    verify(db, rows | expected(1,False),21)
    print("cold reopen, standalone writer refusal and single-record update OK")


def growth(app, root, point):
    db = root/"store"
    run(app, root)
    if point:
        n = kill(app, root, point, after=1024, count=1536, wide=2)
    else:
        n = 1536
        run(app, root, count=n, wide=2)
    run(app, root)
    assert not (db/".bulk.NXKV01").exists()
    rows = {i.to_bytes(2,"big"): b"*" for i in range(1024) if i%2 or i>=2*(n-1024)}
    verify(db, rows, n)
    raw = (db/"tree.nxb").read_bytes()
    assert int.from_bytes(raw[12:20], "big") > 4096
    assert max(len(data) for _, data in slots(raw)) > 4096-16
    print("capacity growth", point or "close", n, len(raw), "OK")


def suite(app, work):
    for point, after in [
            ("accepted", 2), ("accepted", 127), ("kv-frozen", 128), ("kv-slice", 129),
            ("accepted", 131), ("wal-half", 131), ("wal-sync", 131), ("wal-written", 129),
            ("wal-data", 129), ("ready", 129), ("renamed", 129), ("published", 129),
            ("wal-reset", 129), ("kv-slice", 257), ("wal-half", 260), ("accepted", 399),
            *((point, after) for after in (257,385)
              for point in ("kv-tag", "kv-half", "kv-written", "kv-synced", "wal-reset"))]:
        with TemporaryDirectory(dir=work) as tmp:
            check(app, Path(tmp), point, after, again=point in ("kv-slice","kv-half"))
    for point, after in [("kv-slice", 1), ("accepted", 132)]:
        with TemporaryDirectory(dir=work) as tmp:
            check(app, Path(tmp), point, after, wide=True)
    with TemporaryDirectory(dir=work) as tmp:
        damage(app, Path(tmp))
    for point in ("ready", "renamed", ""):
        with TemporaryDirectory(dir=work) as tmp:
            growth(app, Path(tmp), point)
    for point in ("kv-head-check", "kv-synced"):
        with TemporaryDirectory(dir=work) as tmp:
            head_swap(app, Path(tmp), point)
    for test in (corrupt_slots, damaged_redo, missing_epoch, alternate, reopen_write, head_reuse):
        with TemporaryDirectory(dir=work) as tmp:
            test(app, Path(tmp))
    for close in (False, True):
        for test in (failures, slot_failures):
            with TemporaryDirectory(dir=work) as tmp:
                test(app, Path(tmp), close)
    for wide, count in ((False, 400), (True, 150)):
        with TemporaryDirectory(dir=work) as tmp:
            root = Path(tmp)
            times = run(app, root, count=count, wide=wide)
            verify(root/"store", expected(count,wide),count)
            print("normal", count, "wide", wide, "open/close ns", times, flush=True)


if __name__ == "__main__":
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        app = Path(tmp)/"checkpoint"
        build(Path(sys.argv[1]), ROOT/"tests/embedded_checkpoint", app, faults=True, stops=True)
        suite(app, tmp)
