"""Compare adjacent server runs with an optional quick PostgreSQL control. No adoption verdict."""
import csv
from statistics import median

from benchmarks.reports.server_sql import load_sql, preview_failures, read, series
from benchmarks.workloads.embedded import digest
from benchmarks.workloads.embedded_sql import write
from benchmarks.workloads.embedded_sql_model import MEASURES, OPS, ROUNDS, SAMPLES, quick_counts, server_operations


def rows(groups,operations=OPS,*,postgres=False):
    if postgres:
        yield ["初期行数","操作","指標","PostgreSQL","サーバーSQL","サーバーSQL÷PostgreSQL","サーバーSQLが速い巡数","巡数","比較条件"]
    else:
        yield ["初期行数","操作","指標","変更前","変更後","変更後÷変更前","改善した巡数","巡数"]
    for n,group in groups.items():
        for op in operations:
            if op=="preview" and any(r.get("preview_errors") for runs in group.values() for r in runs):
                continue
            reference="postgres" if postgres else "before"
            before,after=(series(group[m],op) for m in (reference,"server"))
            for k in MEASURES:
                a,b=(median(r[k] for r in runs) for runs in (before,after))
                better=sum((y[k]>x[k] if k=="ops_s" else y[k]<x[k])
                           for x,y in zip(before,after,strict=True))
                row=[n,op,k,a,b,b/a,better,len(before)]
                if postgres:
                    row.append("隔離とロールバックの参考比較" if op=="preview" else "同巡簡易比較")
                yield row


def planned_rounds(root,quick):
    if not quick:
        return ROUNDS
    inputs=read(root,"inputs")
    # Older quick runs used two rounds and recorded the operation only.
    count=inputs.get("quick_rounds",2)
    control=inputs.get("quick_postgres",False)
    if (inputs.get("quick")!=quick or type(control) is not bool or
            type(count) is not int or count not in quick_counts(control)):
        raise ValueError("changed quick operation or invalid round count")
    return count


def finish(root,previous,*,quick=None):
    env,groups=load_sql(root/"measured",server_only=True,quick=quick)
    operations=server_operations(quick)
    old=read(previous/"measured","environment")
    count=planned_rounds(root,quick)
    control=env.get("quick_postgres",False)
    if control is not read(root,"inputs").get("quick_postgres",False):
        raise ValueError("changed quick PostgreSQL control")
    if env.get("quick_permutations",False) != (control and count==6):
        raise ValueError("changed quick PostgreSQL schedule")
    assert (env["rounds"],env["measured"])==(count,SAMPLES)
    assert env["versions"]["before"]==old["versions"]["server"]
    # Reuse the verified executable only. Both sides are timed from scratch.
    if tuple(old["operations"])!=server_operations(old.get("quick")) or old["rounds"]!=planned_rounds(previous,old.get("quick")):
        raise ValueError("changed previous operation set or rounds")
    for key in ("cpu","os","python","sdk","cc","sizes","sql","warmup","measured"):
        if env[key]!=old[key]:
            raise ValueError(f"changed previous measurement: {key}")
    data=list(rows(groups,operations))
    reports={"changes":data,"preview-failures":preview_failures(groups)}
    if control:
        reports["postgres"]=list(rows(groups,operations,postgres=True))
        assert len(reports["postgres"])==len(data)
    for name,table in reports.items():
        with (root/(name+".csv")).open("w",encoding="utf-8-sig",newline="") as stream:
            csv.writer(stream,lineterminator="\n").writerows(table)
    missing=len(groups)*len(operations)-(len(data)-1)//len(MEASURES)
    failures=[str(p.relative_to(root)) for p in sorted((root/"logs").glob("*/failed.json"))]
    extra=dict(quick=quick,operations=operations,rounds=count) if quick else {}
    if env.get("quick_permutations"):
        extra.update(quick_permutations=True)
    if control:
        extra.update(quick_postgres=True,control=digest(root/"postgres.csv"),
                     pg_version=env["postgres"],pg_client=env["client"])
    write(root/"finished.json",dict(versions=env["versions"],missing=missing,**extra,
          interruptions=failures,changes=digest(root/"changes.csv"),adopted=False))
    if quick:
        label="quick server comparison with PostgreSQL" if control else "quick server comparison only"
        print(f"{label}, {count} rounds, no adoption verdict")
        for n,op,k,a,b,ratio,better,total in data[1:]:
            print(n,op,k,f"{a:.2f} -> {b:.2f}",f"{(ratio-1)*100:+.1f}%",f"{better}/{total}")
        if control:
            for n,op,k,a,b,ratio,better,total,note in reports["postgres"][1:]:
                print(n,op,k,f"server {b:.2f} PostgreSQL {a:.2f}",f"{better}/{total}",note)
        if missing:
            print("missing",missing,"see preview-failures.csv")
    return 2 if missing or failures else 0
