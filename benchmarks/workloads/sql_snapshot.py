"""Same v5 session and key stream, varying the lifetime of a read snapshot."""
import argparse
import csv
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmarks.workloads.embedded import digest
from benchmarks.workloads.embedded_sql import write
from benchmarks.workloads.embedded_sql_model import ROUNDS, SAMPLES, WARM, setup, stats
from benchmarks.workloads.server_sql import (
    ADMIN, Database, checked, encode, exchange, fingerprint, frame, literal, signature, single)


def point_block(f,held,keys,generation):
    times=[]
    extra=[]
    if held:
        assert single(f,encode("begin"),extra)["tx"]=="active"
    for key in keys:
        result=single(f,encode(literal(0,key)),times)
        assert result["rows"]==[[key,key%97]] and result["generation"]==generation
        assert result["tx"]==("active" if held else "idle")
    if held:
        assert single(f,encode("commit"),extra)["tx"]=="idle"
    return dict(ns=times,boundary_ns=extra)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("server",type=Path)
    parser.add_argument("published",type=Path)
    args=parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    meta=json.loads((args.report/"environment.json").read_text())
    assert (args.report/"complete.json").is_file() and meta["source_sha256"]==signature()
    versions={"server":args.server.resolve(),"published":args.published.resolve()}
    assert {k:digest(v) for k,v in versions.items()}==meta["versions"]
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    n=4096
    keys=[73*i%n for i in range(WARM+SAMPLES)]
    commands=list(setup(n))
    with (out/"snapshot.csv").open("x",encoding="utf-8-sig",newline="") as stream:
        table=csv.writer(stream,lineterminator="\n")
        table.writerow(["巡","方式","巡内順","読取単位","標本数","p50 µs","p95 µs","p99 µs",
                        "BEGIN µs","COMMIT µs","境界込み平均 µs（予熱込み）"])
        for i in range(ROUNDS):
            for mode in (list(versions) if i%2==0 else list(versions)[::-1]):
                with TemporaryDirectory(dir=out) as tmp:
                    db=Database(versions[mode],Path(os.path.relpath(tmp))/"store")
                    db.init()
                    with db.serve(),db.api(ADMIN) as f:
                        for cmd in commands:
                            checked(exchange(f,encode(cmd)))
                        gen=checked(exchange(f,frame(dict(v=5,id="1",op="inspect"))))["generation"]
                        assert int(gen["seq"])==len(commands)
                        before=fingerprint(db.path)
                        for pos,held in enumerate((False,True) if i%4 in (0,3) else (True,False),1):
                            record=point_block(f,held,keys,gen)
                            name="transaction" if held else "autocommit"
                            write(out/f"{i+1:02}-{mode}-{name}.json",record)
                            metric=stats(record["ns"][WARM:])
                            cost=record["boundary_ns"]
                            total=(sum(cost)+sum(record["ns"]))/len(keys)/1000
                            table.writerow([i+1,mode,pos,name,SAMPLES,metric["p50_us"],metric["p95_us"],
                                            metric["p99_us"],*([x/1000 for x in cost] if held else ["",""]),
                                            round(total,4)])
                        assert fingerprint(db.path)==before
                    print(i+1,mode,"OK",flush=True)
    write(out/"complete.json",dict(versions=meta["versions"],driver=digest(Path(__file__)),rows=n))


if __name__=="__main__":
    main()
