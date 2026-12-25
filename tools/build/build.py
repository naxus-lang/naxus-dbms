"""Build with the pinned self-hosted SDK on macOS arm64."""
from pathlib import Path
import shutil
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]


def build(sdk, project=ROOT, profile=False, faults=False, source=ROOT, reuse_all=False,
          latency=False):
    # Old comparison revisions still have io.c and all Naxus modules at the old paths.
    native = source/"src/platform/common/io.c"
    if not native.exists():
        native = source/"io.c"
    if project != ROOT and not (project/"examples").exists() and (source/"examples").exists():
        shutil.copytree(source/"examples", project/"examples")
    nx = sdk.resolve()/"bin/naxus"
    system = Path(sp.check_output(["xcrun", "--show-sdk-path"], text=True).strip())
    with TemporaryDirectory() as tmp:
        obj = Path(tmp)/"io.o"
        defines = ["-DNX_PROFILE"] if profile else []
        if faults:
            defines.append("-DNX_FAULTS")
        if reuse_all:
            defines.append("-DNX_REUSE_ALL")
        if latency:
            defines.append("-DNX_LATENCY")
        sp.run(["cc", *defines, "-std=c11", "-D_DARWIN_C_SOURCE", "-O3", "-Wall", "-Wextra",
                "-Werror", "-iquote", source, "-c", native, "-o", obj], check=True)
        sp.run([nx, "check"], cwd=project, check=True)
        for flags in ((["--release"],) if profile or latency else ([], ["--release"])):
            sp.run([nx, "build", *flags, "--link", obj, "--link", system/"usr/lib/libz.tbd"], cwd=project, check=True)


if __name__ == "__main__":
    build(Path(sys.argv[1]))
