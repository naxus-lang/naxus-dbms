"""Diagnostic run in a temporary build, separate from PostgreSQL timings."""
import csv
import json
from pathlib import Path
import shutil
import statistics
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.build.build import build, ROOT
from benchmarks.workloads.compare import SIZES, rows, identical

PHASES = ["open", "resume", "encode", "flush", "file_sync", "head_sync",
          "dir_before", "rename", "dir_after"]


def profile(sdk):
    with TemporaryDirectory(prefix="nxparts-", dir="/private/tmp") as tmp:
        root = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", root/"naxus.toml")
        shutil.copytree(ROOT/"src", root/"src")
        build(sdk, project=root, profile=True)
        exe = root/"out/release/kv-bulk"
        path = ROOT/"out/append-parts.csv"
        with path.open("w") as f:
            out = csv.writer(f)
            out.writerow(["rows_before", *[k+"_ns" for k in PHASES]])
            for n in SIZES:
                src = root/"src.copy"
                more = root/"extra.copy"
                rows(src, [(1, n)])
                with src.open("rb") as data:
                    sp.run([exe, "load"], cwd=root, stdin=data, capture_output=True, check=True)
                samples = []
                for base in range(n, n+10_000, 1000):
                    rows(more, [(base+1, base+1000)])
                    with more.open("rb") as data:
                        run = sp.run([exe, "append"], cwd=root, stdin=data, capture_output=True, check=True)
                    parts, stats = map(json.loads, run.stderr.splitlines())
                    if len(parts) != len(PHASES) or stats["rows"] != base+1000:
                        raise ValueError(run.stderr)
                    out.writerow([base, *parts])
                    samples.append(parts)
                with src.open("r+b") as data:
                    data.seek(-2, 2)
                    rows(more, [(n+1, n+10_000)])
                    data.write(more.read_bytes()[19:])
                with (root/"dump").open("wb") as data:
                    sp.run([exe, "scan"], cwd=root, stdout=data, stderr=sp.PIPE, check=True)
                identical(src, root/"dump")
                (root/"dump").unlink()
                (root/"tree.nxb").unlink()
                for store in root.glob("nodes.*"):
                    store.unlink()
                print(n, "median ms", dict(zip(PHASES, (round(statistics.median(xs)/1e6, 4)
                                                          for xs in zip(*samples)))),
                      "total", statistics.median(map(sum, samples))/1e6, flush=True)


if __name__ == "__main__":
    profile(Path(sys.argv[1]))
