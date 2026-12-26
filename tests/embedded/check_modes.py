"""Check the same independent application with all three page stores."""
import os
from pathlib import Path
import select
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.embedded import ROOT, build


def run(app, root, mode, kill=False):
    env = dict(os.environ, KV_MODE=str(mode),
               TMPDIR=str(root if mode < 2 else root/"missing"))
    env.pop("KV_HOLD", None)
    if kill:
        env["KV_HOLD"] = "1"
    with sp.Popen([app], cwd=root, env=env, stdin=sp.PIPE, stdout=sp.PIPE,
                  stderr=sp.PIPE, bufsize=0) as p:
        try:
            samples = {}
            if mode != 3:
                for phase in range(4, 10 if kill else 11):
                    assert select.select([p.stdout], [], [], 30)[0], (mode, phase)
                    line = p.stdout.readline()
                    assert line, (mode, phase, p.wait(timeout=2), p.stderr.read())
                    tag, ns, rss, fds, size = map(int, line.split())
                    assert tag == phase
                    if mode:
                        assert fds == int(mode == 1 and phase < 10), line
                        assert (size > 0) == (fds == 1), line
                        if kill and phase == 9:
                            assert list(root.iterdir()) == [root/"source"]
                    samples[tag] = ns, rss, size
            if kill:
                p.kill()
            assert p.wait(timeout=10) == (-signal.SIGKILL if kill else 0), (mode, p.returncode)
            assert not p.stdout.read() and not p.stderr.read()
        finally:
            if p.poll() is None:
                p.kill()
    assert (root/"source").read_bytes() == b"original"
    if mode:
        assert list(root.iterdir()) == [root/"source"]
    if not kill and mode != 3:
        print("mode", mode, "get_us", samples[5][0]/100000,
              "batch4_us", samples[8][0]/20000, "peak_rss", samples[8][1],
              "temporary_bytes", [samples[i][2] for i in (4, 6, 8, 10)])


def main():
    with TemporaryDirectory() as tmp:
        app = Path(tmp).resolve()/"app"
        build(Path(sys.argv[1]), ROOT/"tests/embedded_modes", app)
        for mode in (0, 1, 2, 3):
            root = app.parent/str(mode)
            root.mkdir()
            (root/"source").write_bytes(b"original")
            if mode in (1, 2):
                run(app, root, mode, kill=True)
            run(app, root, mode)
        print("normal embedded modes OK")
        fault_app = app.with_name("fault")
        build(Path(sys.argv[1]), ROOT/"tests/embedded_modes", fault_app, faults=True)
        for mode in (1, 2):
            run(fault_app, app.parent/str(mode), mode)
        print("injected read and publication failures OK")


if __name__ == "__main__":
    main()
