"""Build the Native SQL target from SQL + the generic NWR5 engine, with no examples."""
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]


def build(sdk, output=None, faults=False):
    sdk = sdk.resolve()
    nx = sdk / "bin/naxus"
    json = Path(os.environ.get("JSON_C_PREFIX", "/opt/homebrew/opt/json-c"))
    system = Path(sp.check_output(["xcrun", "--show-sdk-path"], text=True).strip())
    with TemporaryDirectory() as temp:
        # Naxus resolves sibling engine imports relative to the SQL source.
        # C includes use src/... relative to the parent of this project.
        work = Path(temp)/"src"
        shutil.copytree(ROOT/"src/sql", work/"src")
        shutil.copytree(ROOT/"src/platform", work/"platform")
        shutil.copytree(ROOT/"src/engine", work/"engine", ignore=shutil.ignore_patterns("row-policy.nx"))
        shutil.copyfile(work/"engine/adapter/plain.nx", work/"engine/adapter/row-policy.nx")
        (work / "naxus.toml").write_text(
            'name = "naxus-dbms"\nversion = "0.1.0"\ntype = "application"\ntarget = "native"\n')
        sp.run([nx, "check"], cwd=work, check=True)
        for source, obj in (("src/session.c", "session.o"), ("platform/common/io.c", "io.o")):
            sp.run(["cc", "-std=c11", "-D_DARWIN_C_SOURCE", "-DNX_SQL",
                    *(["-DNX_FAULTS"] if faults else []), "-O2", "-Wall", "-Wextra",
                    "-Werror", "-iquote", work.parent, "-I", json/"include", "-I", sdk/"runtime",
                    "-c", work/source, "-o", obj], cwd=work, check=True)
        for profile in ("debug", "release"):
            flags = ["--release"] if profile == "release" else []
            sp.run([nx, "build", *flags, "--link", work/"session.o", "--link", work/"io.o",
                    "--link", system/"usr/lib/libz.tbd", "--link", json/"lib/libjson-c.a"],
                   cwd=work, check=True)
            target = (output or ROOT/"out") / profile
            target.mkdir(parents=True, exist_ok=True)
            shutil.copy2(work/"out"/profile/"naxus-dbms", target)


if __name__ == "__main__":
    build(Path(sys.argv[1]))
