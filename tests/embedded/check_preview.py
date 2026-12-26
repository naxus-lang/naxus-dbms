"""Count real tree mutations independently of the latency benchmark."""
from pathlib import Path
import os
import select
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import verify
from tools.build.embedded import ROOT, build


def check(app, root, mode, kill=False):
    root.mkdir()
    env = dict(os.environ, TMPDIR=str(root), KV_MODE=str(mode))
    env.pop("KV_WAIT", None)
    if kill:
        env["KV_WAIT"] = "1"
    with sp.Popen([app], cwd=root, env=env, stdin=sp.PIPE, stdout=sp.PIPE) as p:
        try:
            assert select.select([p.stdout], [], [], 30)[0]
            row = p.stdout.readline()
            assert row, (mode, p.wait(timeout=5))
            staged, resumed, replaced, synced = map(int, row.split())
            print(mode, kill, staged, resumed, replaced, synced, flush=True)
            # Four changes, four own reads, one range, four DB reads.
            # One persistent freeze rebuilds exactly one four-change group.
            if mode in (1, 2):
                assert (staged, resumed, replaced, synced) == (520, 1170, 0, 0)
            else:
                assert replaced > 0 and synced == 130
                # Mode 3 reloads after two updates in the tenth transaction.
                # Redo = 1 initial insert + 9*4 updates. Rebuild = 2 updates.
                if mode == 3:
                    assert staged == 520 + 37 + 2
                else:
                    assert (staged, resumed) == (524, 1169)
            if kill:
                p.kill()
            assert p.wait(timeout=30) == (-signal.SIGKILL if kill else 0)
        finally:
            if p.poll() is None:
                p.kill()
    if kill:
        assert all((root/"store/wal.d"/s).stat().st_size for s in ("a", "b"))
        sp.run([app], cwd=root, env=dict(env, KV_MODE="4"), timeout=30, check=True)
    if mode in (0, 3):
        verify(root/"store", {b"\x01": b"\x82"}, 131)
    else:
        assert not list(root.iterdir())


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        app = root/"app"
        build(Path(sys.argv[1]), ROOT/"tests/embedded_preview", app, stops=True)
        for mode in range(4):
            check(app, root/str(mode), mode)
        check(app, root/"replay", 0, kill=True)
        print("preview reuse, rollback, remount, freeze and two-epoch replay OK")


if __name__ == "__main__":
    main()
