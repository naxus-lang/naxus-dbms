"""Build the transaction CLI from the actual M29.2 sources and the fixed SDK."""
import argparse
from pathlib import Path
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
CODEC = ROOT.parent / "codec"
sys.path.insert(0, str(CODEC))
from check import require
from check_files import test_sdk


def runtime(sdk, temp):
    local, _ = test_sdk(sdk, temp)
    header = local / "runtime/io_test.h"
    source = header.read_text()
    old = 'return path->len == 9 && !memcmp(path->data, "store.bin", 9);'
    require(source.count(old) == 1, "I/O test hook changed")
    # Count either the write or the subsequent verification read, never both.
    predicate = "if (!is_store(path)) return write(fd, bytes, len);"
    require(source.count(predicate) == 1, "write hook changed")
    source = source.replace(predicate, 'if (trial("read-error") || !is_store(path)) return write(fd, bytes, len);')
    header.write_text(source.replace(old, """
    const char *name = getenv("TX_IO_PATH");
    return name && path->len == strlen(name) && !memcmp(path->data, name, path->len);"""))
    return local


def build(sdk, faults=False):
    with TemporaryDirectory() as tmp:
        temp = Path(tmp)
        if faults:
            sdk = runtime(sdk, temp)
        project = temp / "tx"
        shutil.copytree(ROOT / "src", project / "src")
        shutil.copyfile(ROOT / "naxus.toml", project / "naxus.toml")
        for src in (CODEC / "src").glob("*.nx"):
            if src.name != "main.nx" and not src.name.endswith(".test.nx"):
                shutil.copyfile(src, project / "src" / src.name)
        obj = temp / "sync.o"
        flags = ["-DTX_TEST"] if faults else []
        sp.run(["cc", "-std=c11", "-D_DARWIN_C_SOURCE", "-O2", "-Wall", "-Wextra",
                "-Werror", *flags, "-c", ROOT / "sync.c", "-o", obj], check=True)
        nx = sdk / "bin/naxus"
        sp.run([nx, "check"], cwd=project, check=True)
        for profile in ("debug", "release"):
            options = ["--release"] if profile == "release" else []
            sp.run([nx, "build", *options, "--link", obj], cwd=project, check=True)
            dest = ROOT / "out" / profile
            dest.mkdir(parents=True, exist_ok=True)
            name = "kv-tx-fault" if faults else "kv-tx"
            shutil.copy2(project / "out" / profile / "kv-tx", dest / name)
            print("built", profile, name, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--faults", action="store_true", help="also build isolated fault binaries")
    args = parser.parse_args()
    build(args.sdk.resolve())
    if args.faults:
        build(args.sdk.resolve(), True)
