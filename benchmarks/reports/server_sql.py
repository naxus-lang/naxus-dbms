"""Offline checks and paired reports for the SQL and KV measurements."""
import argparse
import csv
import json
from pathlib import Path
from statistics import median

from benchmarks.reports.embedded_sql import STATUS
from benchmarks.workloads import embedded as kv
from benchmarks.workloads.embedded_sql_model import (
    MEASURES, OPS, ROUNDS, SAMPLES, SIZES, SQL, WARM, gate, server_operations, stats)
from benchmarks.workloads.server_sql import server_order, suite

KV_MODES=(*kv.MODES,*("baseline-"+name for name in kv.MODES[:-1]))
SQL_MODES=tuple(suite(0))
CONTROL="postgres"


def read(folder,name):
    return json.loads((folder/(name+".json")).read_text())


def validate(r,mode,i,operations,count):
    assert (r["mode"],r["round"])==(mode,i)
    assert tuple(r["ns"])==operations
    issues=r.get("preview_errors",[])
    if issues:
        assert len(issues)==1 and mode in ("server","published","before") and "preview" in operations
        issue=issues[0]
        assert 0<=issue["index"]<count+WARM and issue["elapsed"]>0 and issue["error"]
    for op,values in r["ns"].items():
        expected=issues[0]["index"] if op=="preview" and issues else count+WARM
        assert len(values)==expected and all(type(x) is int and x>0 for x in values)


def load_sql(folder,*,server_only=False,quick=None):
    env=read(folder,"environment")
    assert read(folder,"complete")["seconds"]>0
    if env.get("quick")!=quick or (quick and not server_only):
        raise ValueError("quick and full measurements cannot be combined")
    operations=server_operations(quick)
    assert env["warmup"]==WARM and tuple(env["operations"])==operations
    assert tuple(env["sizes"])==SIZES and tuple(env["sql"])==SQL
    control=env.get("quick_postgres",False)
    if type(control) is not bool or (control and not (server_only and quick and env.get("postgres") and env.get("client"))):
        raise ValueError("invalid quick PostgreSQL metadata")
    rotate=env.get("quick_permutations",False)
    if type(rotate) is not bool or (rotate and not (control and env["rounds"]==6)):
        raise ValueError("invalid quick permutation schedule")
    def select(i):
        return server_order(i,control,6 if rotate else None) if server_only else suite(i)
    assert set(env["versions"])==({"server","before"} if server_only else {"server","published"})
    groups={}
    for n in SIZES:
        group=groups[n]={mode:[] for mode in select(0)}
        for i in range(1,env["rounds"]+1):
            for position,mode in enumerate(select(i-1),1):
                r=read(folder,f"{i:02}-{n}-{mode}")
                validate(r,mode,i,operations,env["measured"])
                assert (r["order"],r["rows"])==(position,n)
                assert r["timed"] and r["checked"] and r["failures"]==len(r.get("preview_errors",[])) and not r["retries"]
                if mode==CONTROL:
                    if control:
                        assert not r["settings"]["listen_addresses"] and r["settings"]["max_parallel_workers_per_gather"]=="0"
                    assert all(r["settings"][k]=="on" for k in ("fsync","synchronous_commit","full_page_writes"))
                    assert r["settings"]["wal_sync_method"]=="fsync"
                group[mode].append(r)
    return env,groups


def load_kv(folders,sql_env):
    group={mode:[] for mode in KV_MODES}
    previous=None
    assert len(set(f.resolve() for f in folders))==len(folders)
    for folder in folders:
        env=read(folder,"environment")
        assert (env["measured"],env["warmup"])==(512,WARM)
        for k in ("os","cpu","sdk","postgres","head"):
            assert env[k]==sql_env[k]
        for name,sha in env["source_sha256"].items():
            if name.startswith("src/"):
                assert sha==sql_env["source_sha256"][name]
        if previous:
            for k in ("source_sha256","app","baseline"):
                assert env[k]==previous[k]
            assert env["time"]!=previous["time"]
        previous=env
        runs=[]
        for i in range(1,env["rounds"]+1):
            pairs=[]
            for mode in KV_MODES:
                r=read(folder,f"{i:02}-{mode}")
                validate(r,mode,i,kv.OPS,env["measured"])
                if mode==CONTROL:
                    assert all(r["postgres"][k]=="on" for k in ("fsync","synchronous_commit","full_page_writes"))
                    assert r["postgres"]["wal_sync_method"]=="open_datasync"
                group[mode].append(r)
                runs.append(r)
                pairs.append(r["order"])
            assert sorted(pairs)==list(range(1,len(KV_MODES)+1))
        assert kv.summarize(runs)==read(folder,"summary")
    return group


def series(runs,op):
    entries=[]
    for run in runs:
        times=run["ns"][op][WARM:]
        entries.append(dict(stats(times),samples=len(times),order=run["order"],max_us=max(times)/1000))
    return entries


def compare(family,n,op,group):
    # Do not quote a speed for a failed preview or silently discard a
    # failed round. Other operations and other modes remain independent.
    data={mode:series(runs,op) for mode,runs in group.items()
          if op!="preview" or not any(r.get("preview_errors") for r in runs)}
    control=data[CONTROL]
    assert len(control)>0 and all(len(v)==len(control) for v in data.values())
    assert len({x["samples"] for v in data.values() for x in v})==1
    complete=len(control)>=ROUNDS and control[0]["samples"]>=SAMPLES
    for mode,entries in data.items():
        status=gate(entries,control,mode in ("server","persistent") and op!="preview",complete)
        values={k:median(e[k] for e in entries) for k in MEASURES}
        old="published" if mode=="server" else "baseline-"+mode
        change={}
        if old in data:
            for k in MEASURES:
                before=data[old]
                change[k]=dict(ratio=values[k]/median(x[k] for x in before),
                               shorter=sum(e[k]<b[k] for e,b in zip(entries,before,strict=True)))
        yield dict(family=family,rows=n,op=op,mode=mode,values=values,rounds=entries,
                   comparison=status,vs_published=change)


def preview_failures(groups):
    yield ["初期件数","方式","巡","失敗前の成功数（予熱込み）","失敗までの秒数（接続込み）","理由"]
    for n,group in groups.items():
        for mode,runs in group.items():
            for r in runs:
                for issue in r.get("preview_errors",[]):
                    yield [n,mode,r["round"],issue["index"],round(issue["elapsed"],6),issue["error"]]


def export(records,dest,groups):
    dest.mkdir(parents=True,exist_ok=False)
    with (dest/"preview-failures.csv").open("x",encoding="utf-8-sig",newline="") as f:
        csv.writer(f,lineterminator="\n").writerows(preview_failures(groups))
    with (dest/"summary.json").open("x") as f:
        json.dump(records,f,indent=2)
        f.write("\n")
    start=["試験","初期件数","操作","方式"]
    labels=["成功件数毎秒","p50 µs","p95 µs","p99 µs"]
    with (dest/"operations.csv").open("x",encoding="utf-8-sig",newline="") as a, \
         (dest/"rounds.csv").open("x",encoding="utf-8-sig",newline="") as b:
        table=csv.writer(a,lineterminator="\n")
        detail=csv.writer(b,lineterminator="\n")
        table.writerow([*start,"巡数","標本数",*labels,"p99巡最小 µs","p99巡最大 µs","最大 µs",
                        "対PG速度判定","4指標達成巡数","未達指標",
                        *("対PG比 "+k for k in MEASURES),*("対公開版比 "+k for k in MEASURES),
                        "公開版よりp50が短い巡数","公開版よりp99が短い巡数"])
        detail.writerow([*start,"巡","実行順","標本数",*labels,"最大 µs"])
        for item in records:
            key=[item[k] for k in ("family","rows","op","mode")]
            runs=item["rounds"]
            p99=[x["p99_us"] for x in runs]
            status=item["comparison"]
            ratios=status.get("nx_over_pg",{})
            old=item["vs_published"]
            table.writerow([*key,len(runs),sum(r["samples"] for r in runs),
                            *[round(item["values"][k],4) for k in MEASURES],
                            min(p99),max(p99),max(x["max_us"] for x in runs),
                            STATUS[status["status"]],status.get("passing_rounds","")," ".join(status.get("failed",[])),
                            *[round(ratios[k],6) if ratios else "" for k in MEASURES],
                            *[round(old[k]["ratio"],6) if old else "" for k in MEASURES],
                            *[old[k]["shorter"] if old else "" for k in ("p50_us","p99_us")]])
            for i,r in enumerate(runs,1):
                detail.writerow([*key,i,r["order"],r["samples"],*[round(r[k],4) for k in MEASURES],r["max_us"]])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sql",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("kv",type=Path,nargs="+")
    args=parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    env,groups=load_sql(args.sql)
    kv_group=load_kv(args.kv,env)
    records=[row for op in kv.OPS for row in compare("KV",258,op,kv_group)]
    for n,group in groups.items():
        for op in OPS:
            records.extend(compare("SQL",n,op,group))
    export(records,args.out,groups)


if __name__=="__main__":
    main()
