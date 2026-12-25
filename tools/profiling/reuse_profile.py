"""Isolate the minimum contiguous allocation size on the same verified updates."""
import csv
from pathlib import Path
import shutil
from statistics import median
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from tools.build.build import ROOT, build
from benchmarks.workloads import compare_edits as edits
from tools.reporting.report_edits import check


def profile(sdk):
    with TemporaryDirectory(prefix="nxholes-", dir="/private/tmp") as tmp:
        root = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", root/"naxus.toml")
        shutil.copytree(ROOT/"src", root/"src")
        build(sdk, project=root, reuse_all=True)
        cases = [(1, root/"out/release/kv-bulk"), (32768, edits.EXE)]
        result = ROOT/"out/reuse-threshold.csv"
        with result.open("w", newline="") as f:
            out = csv.writer(f, lineterminator="\n")
            out.writerow(["initial_rows", "run", "min_bytes", "samples", "median_ms", "max_ms",
                          "file_sync_median_ms", "head_median_ms", "reserved_again",
                          "change_bytes", "verified_rows"])
            for n in edits.SIZES:
                edits.base(root/"base", n)
                for run in (1, 2):
                    for limit, exe in (cases if run == 1 else cases[::-1]):
                        with patch.object(edits, "EXE", exe):
                            r = edits.trial(SimpleNamespace(root=root), n, "update", run,
                                            "reuse", split_values=True, series=True)
                        check(r, series=True)
                        samples = r["samples"]
                        elapsed = [s["ns"] for s in samples]
                        sync, head = [median(s["commit_ns"][i] for s in samples)/1e6 for i in (1, 2)]
                        out.writerow([n, run, limit, len(samples), median(elapsed)/1e6, max(elapsed)/1e6,
                                      sync, head, sum(s["reused"] for s in samples),
                                      r["after"]-r["before"], r["verified"]])
                        f.flush()
        print(result)


if __name__ == "__main__":
    profile(Path(sys.argv[1]))
