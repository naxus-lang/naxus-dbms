"""Build the Native I/O probe and check its output in fresh directories."""

from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 research/probes/io/check.py SDK")
    sdk = Path(sys.argv[1]).resolve() / "bin"
    project = Path(__file__).resolve().parent
    subprocess.run([sdk / "naxus-compiler", "--version"], check=True)
    cli = sdk / "naxus"
    subprocess.run([cli, "doctor"], check=True)
    subprocess.run([cli, "check"], cwd=project, check=True)
    for profile in ("debug", "release"):
        flags = ["--release"] if profile == "release" else []
        subprocess.run([cli, "build", *flags], cwd=project, check=True)
        probe = project / "out" / profile / "io-probe"
        for size in (0, 1, 4095, 4096, 4097, 12289):
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                payload = bytes(i % 251 for i in range(size))
                (root / "input.bin").write_bytes(payload)
                subprocess.run([probe], cwd=root, check=True, timeout=10)
                if (root / "output.bin").read_bytes() != payload:
                    raise SystemExit(f"{profile}: mismatch at size {size}")
                print(f"{profile}: {size} bytes OK")


if __name__ == "__main__":
    main()
