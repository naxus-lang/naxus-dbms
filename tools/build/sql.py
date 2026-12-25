"""Build the independent Native SQL application with the pinned SDK."""
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]


def build(sdk):
    sdk = sdk.resolve()
    nx = sdk / "bin/naxus"
    json = Path(os.environ.get("JSON_C_PREFIX", "/opt/homebrew/opt/json-c"))
    with TemporaryDirectory() as temp:
        work = Path(temp)
        shutil.copytree(ROOT / "src/sql", work / "src")
        (work / "naxus.toml").write_text(
            'name = "naxus-dbms"\nversion = "0.1.0"\ntype = "application"\ntarget = "native"\n')
        sp.run([nx, "check"], cwd=work, check=True)
        sp.run(["cc", "-std=c11", "-D_DARWIN_C_SOURCE", "-O2", "-Wall", "-Wextra",
                "-Werror", "-I", json / "include", "-I", sdk / "runtime",
                "-c", "src/session.c", "-o", "session.o"], cwd=work, check=True)
        for profile in ("debug", "release"):
            flags = ["--release"] if profile == "release" else []
            sp.run([nx, "build", *flags, "--link", work / "session.o",
                    "--link", json / "lib/libjson-c.a"], cwd=work, check=True)
            target = ROOT / "out" / profile
            target.mkdir(parents=True, exist_ok=True)
            shutil.copy2(work / "out" / profile / "naxus-dbms", target)


if __name__ == "__main__":
    build(Path(sys.argv[1]))
