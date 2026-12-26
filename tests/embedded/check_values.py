"""Cache visibility, eviction and read failures in a real embedded consumer."""
import os
from pathlib import Path
import select
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import verify
from tools.build.embedded import ROOT, build


def value(key):
    return bytes([key,165])+bytes(518)+bytes([249])


def check(app, root, mode):
    db = root/"store"
    with sp.Popen([app], cwd=root, stdin=sp.PIPE, stdout=sp.PIPE,
                  env=dict(os.environ, KV_MODE=str(mode), TMPDIR=str(root))) as p:
        try:
            for phase in range(1,11):
                assert select.select([p.stdout], [], [], 10)[0], (mode,phase)
                line = p.stdout.readline()
                assert line, (mode,phase,p.wait(timeout=2))
                step, fills, hits, direct = map(int, line.split())
                print(mode, step, fills, hits, direct, flush=True)
                assert step == phase
                if mode == 2:
                    assert (fills,hits,direct) == (0,0,0)  # no duplicate memory store
                elif phase == 1:
                    assert (fills,hits) == (0,0)
                elif phase == 2:
                    parts = fills+hits
                    assert 0 < fills < 16 and hits and parts >= 16
                elif phase == 3:
                    assert fills == 0 and hits > 0
                elif phase == 4:
                    assert fills == 0 and hits == parts
                elif phase == 5:
                    assert fills > 0
                    if mode == 1:
                        assert fills == 1
                elif phase in (6,10):
                    # More than 16 pages and at least one split payload.
                    assert fills > 16 and fills+hits+direct > 192
                    if mode == 0:
                        assert direct > 0
                elif phase == 8:
                    # Two committed reads hit. The preview did not touch the cache.
                    assert fills == 0 and hits == 2*parts
                else:
                    assert fills > 0 and hits > 0
                if mode == 0 and phase == 4:
                    # Change only the last value of a previously cached range.
                    node, = db.glob("nodes.*")
                    raw = node.read_bytes()
                    assert raw.count(value(15)) == 1
                    at = raw.index(value(15))+520
                    with node.open("r+b") as f:
                        f.seek(at)
                        f.write(b"X")
                if mode == 0 and phase == 5:
                    with node.open("r+b") as f:
                        f.seek(at)
                        f.write(raw[at:at+1])
                p.stdin.write(b"K")
                p.stdin.flush()
            assert p.wait(timeout=10) == 0
        finally:
            if p.poll() is None:
                p.kill()
    if mode == 0:
        verify(db, {bytes([i]): value(i) if i else b"" for i in range(192)}, 195)
    else:
        assert not list(root.iterdir())


def suite(app):
    for mode in range(3):
        with TemporaryDirectory(dir=app.parent) as tmp:
            check(app, Path(tmp), mode)


if __name__ == "__main__":
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        app = Path(tmp)/"values"
        build(Path(sys.argv[1]), ROOT/"tests/embedded_values", app, faults=True, stops=True)
        suite(app)
