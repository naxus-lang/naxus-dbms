"""Validate all native benchmark families and report changes per operation."""
from collections import Counter
import csv
import json
from pathlib import Path

from benchmarks.reports import server_sql as report
from benchmarks.reports.embedded_sql import load, restarts
from benchmarks.workloads.embedded import digest, OPS as KV_OPS
from benchmarks.workloads.embedded_sql import write
from benchmarks.workloads.embedded_sql_model import MEASURES, OPS, ROUNDS, SAMPLES, SIZES


def records(root):
    env,sql=report.load_sql(root/"measured")
    kv=report.load_kv([root/"kv1",root/"kv2"],env)
    assert env["rounds"]==ROUNDS and env["measured"]==SAMPLES
    assert all(len(rows)==16 for rows in kv.values())
    items=[entry for op in KV_OPS for entry in report.compare("KV",258,op,kv)]
    for n,group in sql.items():
        for op in OPS:
            items.extend(report.compare("SQL",n,op,group))
    return env,items


def differences(before,after):
    def index(rows):
        return {(r["family"],r["rows"],r["op"],r["mode"]):r["values"] for r in rows}
    left,right=index(before),index(after)
    yield ["試験","初期件数","操作","方式","指標","前回","今回","今回÷前回","変化"]
    for key in sorted(left.keys()|right.keys()):
        for metric in MEASURES:
            a=left.get(key,{}).get(metric)
            b=right.get(key,{}).get(metric)
            if a is None or b is None:
                yield [*key,metric,a,b,None,"欠測"]
            else:
                better=b>a if metric=="ops_s" else b<a
                yield [*key,metric,a,b,b/a,"同値" if a==b else ("改善" if better else "悪化")]


def finish(root,previous):
    env,items=records(root)
    assert items==report.read(root/"csv","summary")
    assert report.read(root/"reads","complete")["versions"]==env["versions"]
    extra=report.read(root/"embedded","environment")
    assert all(env[k]==extra[k] for k in ("sdk","head","rounds","measured","app","client","postgres"))
    load(root/"embedded")
    assert len(list(restarts(root/"restart",root/"embedded")))==1+ROUNDS*len(SIZES)*2
    if previous:
        old,prior=records(previous)
        for k in ("sdk","cpu","os","python","postgres","cc","operations","sql","sizes","client"):
            if old[k]!=env[k]:
                raise ValueError(f"incompatible previous measurement: {k}")
        with (root/"changes.csv").open("w",encoding="utf-8-sig",newline="") as stream:
            csv.writer(stream,lineterminator="\n").writerows(differences(prior,items))
    failures=[str(p.relative_to(root)) for p in sorted((root/"logs").glob("*/failed.json"))]
    counts=Counter(r["comparison"]["status"] for r in items)
    missing=len(KV_OPS)*len(report.KV_MODES)+len(SIZES)*len(OPS)*len(report.SQL_MODES)-len(items)
    assert missing>=0
    stats=dict(missing=missing,interruptions=failures,status=counts,
               previous=str(previous) if previous else None,
               csv=digest(root/"csv/operations.csv"),adopted=False)
    write(root/"finished.json",stats)
    print(json.dumps(stats,ensure_ascii=False),flush=True)
    return 2 if missing or failures else 0
