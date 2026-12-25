"""Equal offered load for five minutes, using only primary keys on both sides."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now, sleep, time_ns

from research.experiments.article_session import OUT, Pg, Session, build_session
from tests.integration.check_articles import row
from benchmarks.workloads.article_soak import cluster, Native, load, memory, operation, require, audit, stats
from tools.reporting.report_article_soak import write


def run(db, nx, minutes, rate):
    n = 100000
    load(db, nx, n, False)
    db.sql("CHECKPOINT")
    master = int((db.pg/"postmaster.pid").read_text().splitlines()[0])
    pg = Pg(db)
    try:
        session = Session(nx.root)
        try:
            clients = {"nx":session, "pg":pg}
            records, samples, model = [], [], {}
            before = time_ns()-now()
            start = now()
            for minute in range(minutes):
                block = {k:[] for k in clients}
                usage = {k:[] for k in clients}
                late = 0
                for i in range(60*rate):
                    j = minute*60*rate+i
                    target = start+j*10**9//rate
                    remaining = target-now()
                    if remaining > 0:
                        sleep(remaining/1e9)
                    args, bounds = operation(j,n)
                    add,change,delete = args
                    model[add[0]], model[change[0]], model[delete] = row(*add),row(*change),None
                    answers = []
                    for name in (("pg","nx") if j%2 else ("nx","pg")):
                        conn = clients[name]
                        w = conn.write(*args)
                        r, result = conn.query(*bounds)
                        block[name].append((w,r))
                        answers.append(result)
                    require(answers[0] == answers[1], ("mismatch", j))
                    late += now() > target+10**9//rate
                    if i%rate == 0:
                        for k,c in clients.items():
                            usage[k].append(memory(c.pid, master if k=="pg" else None))
                samples.append(dict(block=block, memory=usage))
                for name in clients:
                    for index, op in enumerate(("commit","query")):
                        records.append(dict(minute=minute+1,engine=name,op=op,
                                            **stats(x[index] for x in block[name]),
                                            max_rss_mib=max(x["rss"] for x in usage[name])/2**20,
                                            max_footprint_mib=max(x["footprint"] for x in usage[name])/2**20,
                                            late_pairs=late))
                print("minute", minute+1, "elapsed", (now()-start)/1e9, "late",late,flush=True)
            require(abs(time_ns()-now()-before) < 2_000_000_000, "sleep during measurement")
        finally:
            session.kill()
    finally:
        pg.close()
    audit(nx, db, n, minutes*60*rate, model)
    dest = OUT/f"paced-{minutes}-{rate}"
    dest.with_suffix(".json").write_text(json.dumps(samples)+"\n")
    write(dest.with_suffix(".csv"), records)
    failed = []
    for i,op in enumerate(("commit","query")):
        nx_stats, pg_stats = [stats(x[i] for m in samples for x in m["block"][k])
                              for k in ("nx","pg")]
        print(op, nx_stats, pg_stats, flush=True)
        for key in ("median_ms","p95_ms","p99_ms"):
            if nx_stats[key] > pg_stats[key]:
                failed.append((op,key))
    if failed:
        raise SystemExit(f"slower samples: {failed}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--minutes",type=int,default=5)
    p.add_argument("--rate",type=int,default=200)
    args = p.parse_args()
    require(args.minutes>0 and args.rate>0,args)
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    build_session()
    with cluster.cluster() as db, TemporaryDirectory() as root:
        run(db,Native(Path(root)),args.minutes,args.rate)
