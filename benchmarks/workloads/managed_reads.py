"""Isolate cache admission on a saved tree, without changes or background jobs."""
import argparse
import csv
import json
import os
import random
import struct
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare import EXE, SIZES, VALUE
from benchmarks.workloads.compare_edits import base, native, wire, BATCH, SERIES
from benchmarks.workloads.compare_tree_wal import check, client, prepare_pg
from tools.reporting.report_tree_wal import stats


def queries(n,run,kind):
    rng = random.Random(29420+run)
    for i in range(SERIES):
        if not i or kind=="changing":
            ids = sorted(2*k for k in rng.sample(range(1,n+1),BATCH))
            data = wire((k,struct.pack(">Q",k)) for k in ids)
            expected = wire((k,VALUE) for k in ids)
        yield data,expected


def trials(d,n,db=None,previous=None):
    src,batch,result = d/"base",d/"batch",d/"result"
    base(src,n)
    if db:
        prepare_pg(db,src)
    else:
        native(d,"load-reuse",src,result)
    samples = []
    for run in (1,2):
        variants = ["compact","previous","inline","uncached"] if previous else ["managed","uncached"]
        engines = ["pg"] if db else variants[::1 if run==1 else -1]
        for kind in (["repeat","changing"] if run==1 else ["changing","repeat"]):
            for engine in engines:
                if db:
                    group = []
                    for data,expected in queries(n,run,kind):
                        batch.write_bytes(data)
                        db.sql(f"TRUNCATE probes; COPY probes FROM '{batch}' (FORMAT binary); ANALYZE probes")
                        m = db.timed("COPY (SELECT t.k,t.v FROM kv t JOIN probes b ON t.k=b.k "
                                     f"ORDER BY t.k) TO '{result}' (FORMAT binary);")
                        check(result.read_bytes()==expected,"PG output")
                        result.unlink()
                        group.append(m)
                else:
                    env = dict(os.environ,NX_INDEX_MIB="0" if engine=="uncached" else "64",
                               NX_POINT_PARALLEL="0" if engine=="inline" else "1")
                    command = "wal-compact" if previous and engine!="previous" else "wal-reuse"
                    binary = previous if engine=="previous" else EXE
                    with client(d,result,command,binary,env) as c:
                        group = []
                        for data,expected in queries(n,run,kind):
                            batch.write_bytes(data)
                            group.append(c.select(expected))
                        check(not c.jobs,"unexpected background writes")
                print(n,engine,kind,run,flush=True)
                samples.extend(dict(m,engine=engine,kind=kind,run=run,seq=i+1)
                               for i,m in enumerate(group))
    return samples


def report(root,dest):
    records = []
    for n in SIZES:
        for origin in ("pg","nx"):
            rows = json.loads((root/f"reads-{origin}-{n}.json").read_text())
            for engine in (["pg"] if origin=="pg" else ["managed","uncached"]):
                for kind in ("repeat","changing"):
                    g = [x for x in rows if (x["kind"],x["engine"])==(kind,engine)]
                    check([(r["run"],r["seq"]) for r in g]==
                          [(i,j+1) for i in (1,2) for j in range(SERIES)],"incomplete reads")
                    rec = dict(rows=n,engine=engine,kind=kind,**stats(x["ns"] for x in g))
                    for i in (1,2):
                        trial = stats(x["ns"] for x in g if x["run"]==i)
                        rec[f"run{i}_median_ms"] = trial["median_ms"]
                        rec[f"run{i}_max_ms"] = trial["max_ms"]
                    if origin=="nx":
                        check(all(x["rows"]==BATCH for x in g),"read count")
                        for k in ("preads","hits","misses","evictions","bypass"):
                            rec[k] = sum(x[k] for x in g)
                    records.append(rec)
    with (dest/"managed-wal-points.csv").open("w",newline="") as f:
        w = csv.DictWriter(f,records[-1].keys(),lineterminator="\n")
        w.writeheader()
        w.writerows(records)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=("pg","nx","report"))
    p.add_argument("root",type=Path)
    p.add_argument("--dest",type=Path)
    args = p.parse_args()
    if args.action=="report":
        report(args.root,args.dest or args.root)
    else:
        args.root.mkdir(parents=True,exist_ok=True)
        for n in SIZES:
            if args.action=="pg":
                with cluster() as db:
                    data = trials(db.root,n,db)
            else:
                with TemporaryDirectory() as tmp:
                    data = trials(Path(tmp),n)
            (args.root/f"reads-{args.action}-{n}.json").write_text(json.dumps(data)+"\n")
