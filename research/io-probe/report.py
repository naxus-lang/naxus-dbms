"""Validate paired write traces and summarize per-transaction intervals."""
from collections import defaultdict
import csv
from math import ceil
from pathlib import Path
from statistics import median
import sys

from measure import BINS, ROOT


def describe(values):
    ordered = sorted(values)
    n = len(ordered)
    return dict(median=median(ordered),p99=ordered[ceil(.99*n)-1],max=ordered[-1])


def report(dest):
    rows = []
    for name in ("mac","linux","linux-bind"):
        groups = defaultdict(list)
        folder = ROOT/"out" if name=="mac" else ROOT/"out/host"
        with (folder/f"{name}.csv").open() as f:
            for x in csv.DictReader(f):
                assert x["system"]==name
                groups[x["driver"],int(x["bytes"]),int(x["split"]),int(x["reserve"])].append(x)
        for driver in BINS:
            assert (driver,0,0,0) in groups
            for n in (18069,530069):
                for split,reserve in ((1,0),(0,0),(0,1)):
                    if name=="linux-bind" and reserve and not any(k[3] for k in groups):
                        continue
                    assert (driver,n,split,reserve) in groups
        for (driver,n,split,reserve),g in groups.items():
            assert sorted((int(x["run"]),int(x["seq"])) for x in g)==[(i,j) for i in (1,2) for j in range(160)]
            r = dict(system=name,driver=driver,bytes=n,split=split,reserve=reserve,trials=len(g))
            for k in ("write","sync","total","reset"):
                samples = [int(x[k+"_ns"]) for x in g if k!="reset" or int(x["seq"])%10==0]
                for stat,value in describe(samples).items():
                    r[f"{k}_{stat}_ns"] = value
            r["above_10ms"] = sum(int(x["total_ns"])>10_000_000 for x in g)
            rows.append(r)
    dest.mkdir(parents=True,exist_ok=True)
    with (dest/"reserve-os.csv").open("w",newline="") as f:
        out = csv.DictWriter(f,list(rows[0]),lineterminator="\n")
        out.writeheader()
        out.writerows(rows)


if __name__=="__main__":
    report(Path(sys.argv[1]))
