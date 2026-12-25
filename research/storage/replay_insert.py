"""Repeat only the 10M insert block in the original uninstrumented order."""
import csv
import json
from statistics import median

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare_edits import BATCH, COMPARISON, ROOT, SERIES, SIZES, base, trial
from tools.reporting.report_edits import check
from tools.reporting.report_latency import distribution


def measure():
    n = SIZES[-1]
    output = ROOT/"out"/"latency-replay.jsonl"
    with cluster() as db, output.open("w") as f:
        print(json.dumps({"pg":db.sql("select version()"), "batch":BATCH}),file=f)
        base(db.root/"base", n)
        for run in (1,2):
            for engine in (COMPARISON if run==1 else COMPARISON[::-1]):
                r = trial(db,n,"insert",run,engine,split_values=True,series=True)
                check(r,series=True)
                if r["verified"]!=n+SERIES*BATCH:
                    raise ValueError("short replay")
                print(json.dumps(r),file=f,flush=True)
    return output


def report(path):
    with path.open() as f:
        _, *records = map(json.loads,f)
    if [(r["run"],r["engine"]) for r in records] != [
            (run,e) for run in (1,2) for e in (COMPARISON if run==1 else COMPARISON[::-1])]:
        raise ValueError("incomplete replay")
    with path.with_suffix(".csv").open("w",newline="") as f:
        rows = csv.writer(f,lineterminator="\n")
        rows.writerow(["engine","run","samples","median_ms","p95_ms","p99_ms","max_ms",
                       "first7_median_ms","over_50_ms","peak_run","peak_seq",
                       "before_flush_ms","flush_ms","file_sync_close_ms","head_ms",
                       "dir_before_ms","rename_ms","dir_after_ms","verified_per_run"])
        for engine in COMPARISON:
            for run in (1,2,None):
                ts = [(r["run"],s) for r in records if r["engine"]==engine and
                      (not run or run==r["run"]) for s in r["samples"]]
                which,peak = max(ts,key=lambda pair:pair[1]["ns"])
                elapsed = [s["ns"] for _,s in ts]
                tail = [None]*7
                if engine!="pg":
                    phases = peak["commit_ns"]
                    tail = [(peak["ns"]-sum(phases))/1e6]+[t/1e6 for t in phases]
                rows.writerow([engine,run or "both",len(ts),*distribution(elapsed).values(),
                               median(s["ns"] for _,s in ts if s["rep"]<7)/1e6,
                               sum(t>50e6 for t in elapsed),which,peak["rep"]+1,*tail,
                               records[0]["verified"]])


if __name__ == "__main__":
    report(measure())
