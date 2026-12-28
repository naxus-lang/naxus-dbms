"""Regenerate the paired report from individual results, without a DB."""
import argparse
import csv
import json
from pathlib import Path

from benchmarks.workloads.embedded_sql_model import (
    MEASURES, MODES, OPS, POINTS, SIZES, SQL, WARM, stats, summarize)

STATUS={"reference_only":"参考","incomplete":"標本不足・対照なし","below":"速度未達",
        "variable":"速度判定保留","speed_only":"速度条件のみ達成"}


def load(path):
    def read(name):
        return json.loads((path/(name+".json")).read_text())
    meta=read("environment")
    modes=tuple(meta["modes"])
    assert modes in (MODES,MODES[:-1])
    assert tuple(meta["sizes"])==SIZES and meta["warmup"]==WARM
    assert tuple(meta["operations"])==OPS and tuple(meta["sql"])==SQL
    trials=[]
    for n in SIZES:
        for i in range(1,meta["rounds"]+2):
            label=f"{i:02}" if i<=meta["rounds"] else "usage"
            for mode in modes:
                r=read(f"{label}-{n}-{mode}")
                assert (r["rows"],r["round"],r["mode"])==(n,i,mode)
                trials.append(r)
    result=summarize(trials,meta["rounds"],meta["measured"],modes)
    assert {str(k):v for k,v in result.items()}==read("summary")
    return result,trials


def latency(table):
    yield ["元の行数","操作","方式","判定対象","判定","4指標を満たした巡数","総巡数",
           "成功件数毎秒","p50 µs","p95 µs","p99 µs","最大 µs","p99 巡最低 µs","p99 巡最高 µs",
           "件数毎秒比","p50比","p95比","p99比","未達指標"]
    for n,entry in table.items():
        for op in OPS:
            check=entry["performance"][op]
            for mode,data in entry["series"].items():
                row=data[op]
                p99=[x["p99_us"] for x in row["rounds"]]
                applies=mode=="persistent" and op!="preview"
                status=check if applies else {"status":"reference_only"}
                ratios=status.get("nx_over_pg",{})
                yield [n,op,mode,"永続対PG" if applies else "参考",STATUS[status["status"]],
                       status.get("passing_rounds",""),len(p99),
                       *[round(row["median"][key],4) for key in MEASURES],
                       row["max_us"],min(p99),max(p99),
                       *[round(ratios[k],6) if k in ratios else "" for k in MEASURES],
                       " ".join(status.get("failed",()))]


def resources(trials):
    keys=("peak_rss","rss","heap","footprint","backend_rss","backend_footprint","bytes",
          "allocated","wal","relation","lsn","written","backend_written")
    yield ["元の行数","方式","観測点",*keys]
    for r in trials:
        if not r["timed"]:
            for label in POINTS:
                yield [r["rows"],r["mode"],label,*[r["points"][label].get(k,"") for k in keys]]


def rounds(trials):
    yield ["元の行数","巡","実行順","方式","操作","標本数","成功件数毎秒","p50 µs","p95 µs","p99 µs","最大 µs"]
    for r in trials:
        if r["timed"]:
            for op in OPS:
                times=r["ns"][op][WARM:]
                result=stats(times)
                yield [r["rows"],r["round"],r["order"],r["mode"],op,len(times),
                       *[round(result[k],4) for k in MEASURES],max(times)/1000]


def restarts(path, report):
    env=json.loads((path/"environment.json").read_text())
    base=json.loads((report/"environment.json").read_text())
    assert (env["sdk"],env["source"])==(base["sdk"],base["source_sha256"])
    assert env["rounds"]==base["rounds"] and "postgres" in base["modes"]
    yield ["元の行数","巡","方式","再起動から取得終了 ns","PG受付まで ns","Naxus確定世代"]
    for n in SIZES:
        for i in range(1,env["rounds"]+1):
            for mode in ("persistent","postgres"):
                r=json.loads((path/f"{i:02}-{n}-{mode}.json").read_text())
                assert (r["rows"],r["round"],r["mode"])==(n,i,mode) and r["ns"]>0
                if mode=="postgres":
                    assert r["automatic_recovery"] and 0<r["ready_ns"]<r["ns"]
                    trial=json.loads((report/f"{i:02}-{n}-{mode}.json").read_text())
                    assert r["settings"]==trial["settings"]
                else:
                    assert not r["wal_pending"]
                yield [n,i,mode,r["ns"],r.get("ready_ns",""),r.get("seq","")]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--restart",type=Path)
    args=parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    table,trials=load(args.report)
    reports={"latency":latency(table),"resources":resources(trials),"rounds":rounds(trials)}
    if args.restart:
        reports["restart"]=list(restarts(args.restart,args.report))
    args.out.mkdir(parents=True,exist_ok=False)
    for name,records in reports.items():
        with (args.out/f"{name}.csv").open("x",encoding="utf-8-sig",newline="") as f:
            csv.writer(f,lineterminator="\n").writerows(records)


if __name__=="__main__":
    main()
