"""Validate input order, round counts and results of the follow-up studies."""
import csv
import json
from pathlib import Path
from statistics import median, quantiles
import sys

from check import eq
from public_probe import rotate
from compare import SIZES
import mutation_probe as edits
import selectivity as rates


def read(tag, engines, rounds, warm, op=None):
    with tag.with_suffix(".csv").open() as f:
        samples=list(csv.DictReader(f))
    n=int(tag.name.split("-")[0])
    eq(len(samples),len(engines)*(rounds+warm)*(len(edits.OPS) if op else 1))
    pool = {(int(x["trial"]), x["engine"]):x for x in samples if x.get("op")==op}
    eq(len(pool), len(engines)*(rounds+warm))
    offset=edits.OPS.index(op)*2 if op else 0
    for trial in range(-warm, rounds):
        for pos,e in enumerate(rotate(engines,trial+offset)):
            x=pool[trial,e]
            eq((int(x["position"]), int(x["n"])),(pos,n))
            if int(x["ns"]) <= 0:
                raise ValueError(x)
    return pool, json.loads(tag.with_suffix(".json").read_text())


def summarize(folder, sizes=SIZES):
    for n in sizes:
        for permille in rates.RATES:
            s, meta = read(folder/f"{n}-{permille}", rates.METHODS,12,3)
            total=rates.total(n,permille)
            for x in s.values():
                eq((int(x["permille"]),int(x["sum"])),(permille,total))
            plans=meta["pg"][0]["Plan"]
            while plans.get("Plans"):
                plans=plans["Plans"][0]
            common=dict(rows=n,permille=permille,published=n//1000*permille,score_sum=total,
                        nx_index_bytes=n//1000*permille*8+16,pg_index_bytes=meta["pg_index"],
                        pg_plan=plans["Node Type"]+" "+plans.get("Index Name",""),
                        duck_plan="Index Scan" if "Index Scan" in meta["duck"] else "Sequential Scan")
            for e in rates.METHODS:
                times=[int(s[t,e]["ns"]) for t in range(12)]
                q1,_,q3=quantiles(times,n=4,method="inclusive")
                row=dict(common,engine=e,trials=len(times),p25_us=q1/1000,
                         median_us=median(times)/1000,p75_us=q3/1000,single_internal_us="",
                         repeated_internal_us="",faster_than_both="")
                if e in rates.LAYOUTS or e.endswith("_scan"):
                    # The clock can return zero on sub-microsecond operations.
                    row["single_internal_us"]=median(int(s[t,e]["internal"]) for t in range(12))/1000
                if e in rates.LAYOUTS:
                    if permille==1:
                        eq(len(meta[e+"_256"]),12)
                        row["repeated_internal_us"]=median(meta[e+"_256"])/256000
                    row["faster_than_both"]=sum(ns < min(int(s[t,c]["ns"]) for c in ("pg","duck"))
                                                 for t,ns in enumerate(times))
                yield row


def mutation_summary(folder, sizes=SIZES):
    for n in sizes:
        for op in edits.OPS:
            samples, checks=read(folder/str(n),edits.METHODS,120,edits.WARM,op)
            eq([c["trial"] for c in checks],[-1,59,119])
            for x in samples.values():
                trial=int(x["trial"])
                removed=(trial+edits.WARM+(1 if op=="delete" else 0))//2
                eq((int(x["keys"]),int(x["published"])),(32,n//1000-removed))
            for e in edits.METHODS:
                times=sorted(int(samples[t,e]["ns"]) for t in range(120))
                yield dict(rows=n,op=op,engine=e,trials=len(times),batch=32,
                           median_ms=median(times)/1e6,p95_ms=times[113]/1e6,
                           p99_ms=times[118]/1e6,max_ms=times[-1]/1e6)


if __name__ == "__main__":
    which, folder = sys.argv[1:]
    rows=list({"rates":summarize, "edits":mutation_summary}[which](Path(folder)))
    writer=csv.DictWriter(sys.stdout, rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
