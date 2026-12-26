"""Check the caller's signal state through successful and failed KV calls."""
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import verify
from tools.build.embedded import ROOT, build


def main(sdk):
    for faults in (False, True):
        with TemporaryDirectory(dir=ROOT/".work") as tmp:
            app = Path(tmp)/"mask"
            build(sdk, ROOT/"tests/embedded_mask", app, faults=faults)
            for mode in range(3):
                root = app.parent/str(mode)
                root.mkdir()
                env = dict(os.environ, KV_MODE=str(mode), TMPDIR=str(root))
                sp.run([app], cwd=root, env=env, timeout=20, check=True)
                if mode == 0:
                    rows = {bytes([0,i]): bytes([i])+bytes(4095) for i in range(256)}
                    rows[b"\xff"] = b"*"
                    verify(root/"store", rows, 258)
                else:
                    assert not list(root.iterdir())
                print("mask, pending signal, handler and rollback OK", mode, "faults", faults)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
