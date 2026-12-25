"""Compare identical update streams with the initial index pre-read separately."""
import csv
import json
from pathlib import Path
import sys

from benchmarks.workloads.compare_edits import OPS, SIZES
from benchmarks.workloads.compare_tree_wal import check
from tools.reporting.report_tree_wal import stats, validate


def report(root):
    n = SIZES[-1]
    original = {}
    for test in ("tree-wal-burst","tree-wal-burst-warm"):
        combined = []
        for i in (1,2):
            d = json.loads((root/test/f"{n}-{i}.json").read_text())
            validate(d,True)
            logical = [(r["op"],r["seq"],r["wal"]["size"],r["wal"]["reads"]) for r in d["samples"]]
            if "prefetch_ns" not in d:
                original[i] = logical
            else:
                check(logical==original[i],i)
                check(d["index_bytes"]==d["initial"]["bytes"]-32-n*516,d["index_bytes"])
            combined.extend(d["samples"])
            warm = d.get("prefetch_ns",0)
            for op in OPS:
                group = [r["wal"] for r in d["samples"] if r["op"]==op]
                peak = max(group,key=lambda r:r["ns"])
                job = next((k for k in d["cuts"] if k["start"]<=peak["start"]<k["end"]), None)
                yield dict(series=test,run=i,op=op,**stats([r["ns"] for r in group]),
                           sum_read_ms=sum(r["read_ns"] for r in group)/1e6,
                           prefetch_ms=warm/1e6,complete_ms=d["complete_ns"]/1e6,
                           including_prefetch_ms=(warm+d["complete_ns"])/1e6,
                           peak_seq=group.index(peak)+1,peak_read_ms=peak["read_ns"]/1e6,
                           peak_sync_ms=peak["sync_ns"]/1e6,peak_join_ms=peak["join_ns"]/1e6,
                           concurrent_worker_ms=(job["end"]-job["start"])/1e6 if job else "",
                           concurrent_data_sync_ms=job["sync_ns"]/1e6 if job else "")
        for op in OPS:
            yield dict(series=test,run="both",op=op,
                       **stats([r["wal"]["ns"] for r in combined if r["op"]==op]))


if __name__=="__main__":
    source,dest = map(Path,sys.argv[1:])
    rows = list(report(source))
    with (dest/"tree-wal-prefetch.csv").open("w",newline="") as f:
        writer = csv.DictWriter(f,rows[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
