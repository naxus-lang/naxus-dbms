"""Run after building on macOS and starting the dedicated Ubuntu guest."""
from pathlib import Path
import re
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from time import monotonic_ns

MODULE = "tests.integration.check_restore"


def remote(command, **kwargs):
    return sp.run(["sh", "tools/build/ubuntu-vm.sh", "ssh", command],
                  timeout=180, check=True, **kwargs)


def run(remote=remote):
    guest = remote("umask 077; mktemp -d /tmp/m297.XXXXXXXX",
                   stdout=sp.PIPE, text=True).stdout.strip()
    if not re.fullmatch(r"/tmp/m297\.[a-zA-Z0-9]{8}", guest):
        raise ValueError("unexpected guest path")
    prefix = f"set -eu; umask 077; cd {guest}; "
    try:
        archive = sp.check_output([
            "tar", "--no-xattrs", "-cf", "-", "src", "examples/articles", ".naxus/cache/self/main.ll",
            "tools/__init__.py", "tools/build/linux-build.sh", "tools/build/build.py",
            "tools/build/__init__.py", "tools/backup", "tests", "research/__init__.py",
            "research/codec/check.py", "-C", ".work/sdk", "runtime"])
        remote(prefix+"tar xf -; uname -srvm; python3 -V; "
               "sh tools/build/linux-build.sh .naxus/cache/self/main.ll", input=archive)
        with TemporaryDirectory() as tmp:
            for i in range(1, 4):
                name = f"run{i}"
                path = Path(tmp)/name
                sp.run([sys.executable, "-B", "-m", MODULE, "source", path], check=True)
                with path.open("rb") as stream:
                    start = monotonic_ns()
                    remote(prefix+f"cat > {name}", stdin=stream)
                    print(name, "transfer_ms", (monotonic_ns()-start)/1e6, flush=True)
                remote(prefix+f"python3 -B -m {MODULE} guest {name}")
    finally:
        remote(f"""python3 -c 'import shutil; shutil.rmtree("{guest}")'""")


if __name__ == "__main__":
    run()
