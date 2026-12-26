"""Kill an independent host at storage boundaries, then reopen twice."""
from contextlib import contextmanager
import os
from pathlib import Path
import select
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import BEFORE, AFTER, verify, snapshot
from tools.build.embedded import ROOT, build


def environment(root, scenario, point=""):
    return dict(os.environ, KV_SCENARIO=str(scenario), KV_STOP=point, TMPDIR=str(root))


def run(app, root, scenario=0):
    sp.run([app], cwd=root, env=environment(root, scenario), check=True, timeout=10)


@contextmanager
def stopped(app, root, scenario, point):
    with sp.Popen([app], cwd=root, env=environment(root, scenario, point),
                  stdin=sp.PIPE, stdout=sp.PIPE) as p:
        try:
            assert select.select([p.stdout], [], [], 10)[0], point
            assert p.stdout.readline() == (point+"\n").encode(), (scenario, point, p.poll())
            yield
        finally:
            if p.poll() is None:
                p.kill()
            assert p.wait(timeout=10) == -signal.SIGKILL, point


def check(app, root, scenario, point, redo=False):
    db = root/"store"
    if scenario == 2:
        run(app, root, 1)
    with stopped(app, root, scenario, point):
        before = snapshot(db)
        run(app, root, 3)
        assert snapshot(db) == before
    if redo:
        with stopped(app, root, 0, "ready"):
            run(app, root, 3)
    seq = 0 if scenario != 2 else 1 if point in ("tx-staged", "wal-half") else 2
    for _ in range(2):
        run(app, root)
        assert not list(db.glob(".bulk.*")) and not list(db.glob(".wal.*"))
        assert (db/"KV_FORMAT").read_bytes() == b"NXKV1"
        assert len(list(db.glob("nodes.*"))) == 1
        verify(db, ({}, BEFORE, AFTER)[seq], seq)
    # Prove the recovered DB accepts a distinct write, never retry the group.
    run(app, root, 6)
    verify(db, ({}, BEFORE, AFTER)[seq] | {bytes([8]): b"*"}, seq+1)
    print(scenario, point, "redo interrupted" if redo else "", "OK", flush=True)


def protect(app, root):
    db = root/"store"
    db.mkdir(mode=0o700)
    run(app, root, 4)
    assert not list(db.iterdir())
    db.rmdir()
    run(app, root, 1)
    source = root/"source"
    source.write_bytes(b"original")
    source.chmod(0o600)
    stage = db/".bulk.NXKV01"
    stage.symlink_to(source)
    run(app, root, 4)
    assert stage.is_symlink()
    stage.unlink()
    os.link(source, stage)
    run(app, root, 4)
    assert stage.read_bytes() == b"original"
    stage.unlink()
    stage.write_bytes(b"foreign")
    stage.chmod(0o600)
    run(app, root, 4)
    assert stage.read_bytes() == b"foreign"
    stage.unlink()
    with stopped(app, root, 2, "head"):
        pass
    tag = "org.naxus.kv.stage.v1"
    saved = sp.check_output(["xattr", "-px", tag, stage]).decode().split()
    stage.rename(root/"saved")
    stage.write_bytes(b"copied")
    stage.chmod(0o600)
    sp.run(["xattr", "-wx", tag, "".join(saved), stage], check=True)
    run(app, root, 4)
    assert stage.read_bytes() == b"copied"
    stage.unlink()
    (root/"saved").rename(stage)
    run(app, root)
    verify(db, AFTER, 2)
    assert source.read_bytes() == b"original"
    print("foreign, links and copied tag OK")


def corruption(app, root):
    db = root/"store"
    run(app, root, 1)
    with stopped(app, root, 2, "wal-sync"):
        pass
    log, = [f for f in (db/"wal.d").iterdir() if f.stat().st_size]
    good = log.read_bytes()
    log.write_bytes(good[:-1]+bytes([good[-1] ^ 1]))
    damaged = snapshot(db)
    for _ in range(2):
        run(app, root, 4)
        assert snapshot(db) == damaged
    log.write_bytes(good)
    run(app, root)
    verify(db, AFTER, 2)
    print("complete damaged WAL preserved OK")


def interrupted_create(app, root):
    db = root/"store"
    with stopped(app, root, 0, "data"):
        pass
    node, = db.glob("nodes.*")
    node.rename(root/"node")
    node.write_bytes(b"unrelated")
    node.chmod(0o600)
    run(app, root, 4)
    assert node.read_bytes() == b"unrelated"
    node.unlink()
    (root/"node").rename(node)
    with stopped(app, root, 0, "logs-ready"):
        pass
    slot = db/".wal.NXKV01"
    (slot/"a").write_bytes(b"unpublished data")
    run(app, root, 4)
    assert (slot/"a").read_bytes() == b"unpublished data"
    assert (slot/"b").exists()
    (slot/"a").write_bytes(b"")
    run(app, root)
    verify(db, {}, 0)
    print("replacement node and nonempty staged log protected OK")


def temporary(app, root):
    with stopped(app, root, 5, "temporary-named"):
        slot, = root.iterdir()
        assert slot.stat().st_size == 0
        run(app, root, 5)
        assert list(root.iterdir()) == [slot]
        with stopped(app, root, 5, "temporary-named"):
            assert len(list(root.iterdir())) == 2
    assert slot.exists()
    run(app, root, 5)
    assert not list(root.iterdir())
    slot.write_bytes(b"foreign")
    slot.chmod(0o600)
    run(app, root, 5)
    assert slot.read_bytes() == b"foreign"
    print("temporary live, abandoned, foreign OK")


def main():
    with TemporaryDirectory(dir=ROOT/".work") as work:
        app = Path(work)/"recovery"
        build(Path(sys.argv[1]), ROOT/"tests/embedded_recovery", app, stops=True)
        for scenario, points in (
                (0, "initializing written data head-stage head ready renamed published "
                    "log-stage logs-ready format-ready format-published"),
                (2, "tx-staged wal-half wal-sync wal-chunk wal-written wal-data "
                    "head-stage head ready renamed published wal-reset acknowledged")):
            for point in points.split():
                with TemporaryDirectory(dir=work) as tmp:
                    check(app, Path(tmp), scenario, point)
        with TemporaryDirectory(dir=work) as tmp:
            check(app, Path(tmp), 2, "wal-sync", redo=True)
        for case in (protect, corruption, interrupted_create, temporary):
            with TemporaryDirectory(dir=work) as tmp:
                case(app, Path(tmp))


if __name__ == "__main__":
    main()
