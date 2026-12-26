"""Check reuse, committed cache isolation and cold reload on file changes."""
from pathlib import Path
import select
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import verify, advance
from tools.build.embedded import ROOT, build


def main(sdk):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        root = Path(tmp)
        app = root/"resident"
        build(sdk, ROOT/"tests/embedded_resident", app, stops=True)
        db = root/"store"
        with sp.Popen([app], cwd=root, stdin=sp.PIPE, stdout=sp.PIPE) as p:
            try:
                for phase in range(9):
                    assert select.select([p.stdout], [], [], 10)[0], phase
                    line = p.stdout.readline()
                    assert line, (phase, p.wait(timeout=2))
                    step, loads, reuses, hits, fds = map(int, line.split())
                    print("phase, loads, reuses, hits, fds:", line.decode().strip())
                    assert phase == step
                    assert fds == (0, 8, 8, 8, 8, 5, 8, 0, 0)[phase]
                    assert loads == (0, 4, 5, 6, 7, 7, 8, 9, 10)[phase]
                    if phase == 1:
                        assert reuses == 404 and hits >= 398
                    elif phase == 2:
                        head = (db/"tree.nxb").read_bytes()
                        node, = db.glob("nodes.*")
                        original = node.read_bytes()
                        damaged = bytearray(original)
                        damaged[int.from_bytes(head[48:56], "big")] ^= 1
                        node.write_bytes(damaged)
                    elif phase == 3:
                        node.write_bytes(original)
                    elif phase == 4:
                        (db/"wal.d/b").rename(db/"held")
                    elif phase == 5:
                        (db/"held").rename(db/"wal.d/b")
                    elif phase == 6:
                        copy = db/"copy"
                        copy.write_bytes(head)
                        copy.chmod(0o600)
                        copy.replace(db/"tree.nxb")
                    advance(p)
                assert p.wait(timeout=10) == 0
            finally:
                if p.poll() is None:
                    p.kill()
        verify(db, {b"\0": b"c"}, 2)
        verify(root/"other", {b"\0": b"*"}, 1)
        expected = {bytes([i]): bytes([i])+bytes(16382)+bytes([255-i]) for i in range(64)}
        expected[bytes([0])] = bytes([99])
        verify(root/"large", expected, 2)
        print("resident reuse, corruption, missing WAL, replacement, large arena, close OK")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
