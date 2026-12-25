"""Replay the first 26 rounds of the change study, instrumenting Native I/O only."""
import csv
from pathlib import Path
import statistics
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from check import ROOT, create, eq
from check_snapshots import test_binary, validate, encode
from mutation_probe import METHODS, OPS, SIZES, workload
from public_probe import rotate

PHASES = ("clone", "mapped", "rows", "tail", "sync", "rename", "done", "pwrite", "get")
NATIVE = METHODS[:4]


def measure(exe, n, root):
    print("preparing", n, flush=True)
    for kind in ("row", "column"):
        path = root/(kind+"_plain")
        create(path, n, 1, kind=="column", exe)
        dest = root/(kind+"_index")
        dest.mkdir()
        sp.run(["/bin/cp", "-c", path/"table.bin", dest/"table.bin"], check=True)
        sp.run([exe,"index"], cwd=dest, check=True)
    results = []
    print("profiling", n, flush=True)
    for trial, op, changes, state, _ in workload(n, 24):
        order = rotate(METHODS, trial+OPS.index(op)*2)
        for e in (x for x in order if x in NATIVE):
            res = sp.run([exe,"edit"], input=encode(changes), cwd=root/e,
                         capture_output=True, check=True)
            spans = {k:int(v) for k,v in (line.split() for line in res.stderr.decode().splitlines())}
            eq(tuple(spans), PHASES)
            # The reads and writes are a subset of the edit stage.
            spans["rows"] -= spans["pwrite"] + spans["get"]
            if min(spans.values()) < 0:
                raise ValueError(spans)
            if trial >= 0:
                results.append(dict(n=n,engine=e,op=op,trial=trial,**spans))
    for e in NATIVE:
        validate(exe, root/e, n, e.startswith("column"), e.endswith("index"), state)
    return results


def run(sdk):
    dest=ROOT/"out"
    dest.mkdir(exist_ok=True)
    with test_binary(sdk, False, profile=True) as build:
        with (dest/"phase-cost.csv").open("w",newline="") as f:
            w=csv.writer(f,lineterminator="\n")
            w.writerow(["rows","engine","op","trials",*[p+"_mean_ms" for p in PHASES]])
            for n in SIZES:
                with TemporaryDirectory(dir="/private/tmp") as tmp:
                    samples = measure(build/"release/table-probe", n, Path(tmp))
                with (dest/f"phase-samples-{n}.csv").open("w",newline="") as raw:
                    writer=csv.DictWriter(raw,samples[0].keys())
                    writer.writeheader()
                    writer.writerows(samples)
                for e in NATIVE:
                    for op in OPS:
                        group=[s for s in samples if s["engine"]==e and s["op"]==op]
                        eq(len(group),24)
                        w.writerow([n,e,op,len(group),*[f'{statistics.mean(x[p] for x in group)/1e6:.6f}'
                                                      for p in PHASES]])
                f.flush()
                print("verified", n, flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
