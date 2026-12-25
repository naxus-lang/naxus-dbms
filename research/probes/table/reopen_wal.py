"""Repeat startup against identical files. Do not reset the OS cache."""
import csv
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from check import ROOT, eq
from check_snapshots import test_binary
from check_wal import client, fixture
from mutation_probe import workload
from public_probe import LAYOUTS, rotate

N = 10_000_000


def repeat(exe, root):
    pending = {}
    for name in LAYOUTS:
        path = root/name
        fixture(exe,path,N,name=="column")
        with client(exe,path) as c:
            for _,_,changes,state,public in workload(N,120):
                c.edit(changes)
            c.call(18)
            pending[name] = 366-c.details()["cut"]
            eq(c.stats()["wal_bytes"],pending[name]*416)
        print(name, "ready", flush=True)
    total = sum(state.get(i,(1,i%97))[1] for i in public)
    for phase in ("replay","clean"):
        for k in range(16):
            for name in rotate(LAYOUTS,k):
                with client(exe,root/name) as c:
                    eq(c.initial["seq"],366)
                    eq(c.initial["replayed"],pending[name] if phase=="replay" else 0)
                    eq(c.call(2)[1],[total])
                    pool = (root/name/"table.pool").stat()
                    yield dict(rows=N,engine=name,phase=phase,trial=k,
                               pool_length=pool.st_size,pool_allocated=pool.st_blocks*512,
                               manifest_bytes=(root/name/"table.pages").stat().st_size,
                               open_ms=c.open_ns/1e6,replayed=c.initial["replayed"],total=total)
        for name in LAYOUTS:
            with client(exe,root/name) as c:
                c.verify(state,public)
                if phase=="replay":
                    c.call(3)
                    c.call(6)
        print(phase, "verified", flush=True)


if __name__ == "__main__":
    with test_binary(Path(sys.argv[1]),False) as build, TemporaryDirectory(dir="/private/tmp") as d:
        rows = list(repeat(build/"release/table-probe",Path(d)))
    (ROOT/"out").mkdir(exist_ok=True)
    with (ROOT/"out/background-reopen.csv").open("w") as f:
        out = csv.DictWriter(f, rows[0].keys(),lineterminator="\n")
        out.writeheader()
        out.writerows(rows)
