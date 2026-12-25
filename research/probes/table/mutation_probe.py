"""Change public membership, scores and logical existence in synchronized batches."""
import argparse
from contextlib import ExitStack
import csv
import json
from pathlib import Path
import random
import statistics
import subprocess as sp
from time import perf_counter_ns

from check import ROOT, create, eq, fields
from check_snapshots import test_binary, commit, validate
from compare import SIZES, cluster, duckdb, setup
from public_probe import rotate

METHODS = ("row_plain", "column_plain", "row_index", "column_index", "pg", "duck")
OPS = ("toggle", "score", "delete")
WARM = 2


def workload(n, rounds):
    state = {}
    public = set(range(1000, n+1, 1000))
    rng = random.Random(29145)
    for trial in range(-WARM, rounds):
        def score(i):
            return state.get(i, (0, i%97))[1]

        def private(count):
            selected = set()
            while len(selected) < count:
                i = rng.randrange(1, n+1)
                if i not in public and state.get(i, (0, 0))[0] != 2:
                    selected.add(i)
            return sorted(selected)

        for op in OPS:
            if op == "toggle":
                changes = [(i, 0, score(i)) for i in rng.sample(sorted(public), 16)]
                changes.extend((i, 1, score(i)) for i in private(16))
            elif op == "score":
                changes = [(i, 1, (score(i)+19) % 97) for i in rng.sample(sorted(public), 32)]
            else:
                # Keep >=32 public rows even on the smallest 0.1% fixture.
                k = trial % 2
                changes = [(i, 2, 0) for i in private(32-k) + rng.sample(sorted(public), k)]
            for i, p, v in changes:
                state[i] = (p, v)
                if p == 1:
                    public.add(i)
                else:
                    public.discard(i)
            yield trial, op, sorted(changes), state, public


def sql_for(op, changes):
    if op == "delete":
        return "delete from articles where id in (" + ",".join(str(i) for i,_,_ in changes) + ")"
    values = ",".join(f"({i},{p},{s})" for i,p,s in changes)
    return ("update articles set published=d.flag, score=d.points from (values "
            +values+") as d(k,flag,points) where articles.id=d.k")


def verify_sql(db, duck, state, public, n):
    keys = sorted(state)
    for start in range(0, len(keys), 1000):
        ids = keys[start:start+1000]
        q = "select * from articles where id in (" + ",".join(map(str,ids)) + ") order by id"
        want = []
        for i in ids:
            flag, score = state[i]
            if flag != 2:
                row = fields(i)
                row[1],row[2] = score,flag
                want.append(tuple(row+["x"*504+f"{i:08}"]))
        if duck is not None:
            eq(duck.execute(q).fetchall(), want)
        pg = [r.split("|") for r in db.sql(q).splitlines()]
        eq([tuple([*map(int, r[:8]),r[8]]) for r in pg], want)
    q = "select count(*),sum(published),sum(published*score) from articles"
    want = (n-sum(v[0]==2 for v in state.values()), len(public),
            sum(state.get(i, (1, i%97))[1] for i in public))
    eq(db.sql(q), "|".join(map(str,want)))
    if duck is not None:
        eq(duck.execute(q).fetchone(), want)


def measure(exe, n, rounds, out):
    print("start", n, flush=True)
    rows = []
    with cluster() as db, ExitStack() as stack:
        root = db.root
        duck = stack.enter_context(duckdb.connect(str(root/"change.duckdb"),
                                                   config={"threads":"1","memory_limit":"2GB"}))
        setup(db.sql, "pg", n, 1)
        db.sql("drop index article_stats")
        db.sql("create index article_public on articles(id) include(score) where published=1")
        setup(duck.execute, "duck", n, 1)
        duck.execute("create index article_public on articles(published)")
        db.sql("checkpoint")
        duck.execute("checkpoint")
        for layout in ("row", "column"):
            src = root/(layout+"_plain")
            dest = root/(layout+"_index")
            create(src, n, 1, layout=="column", exe)
            dest.mkdir()
            sp.run(["/bin/cp", "-c", src/"table.bin", dest/"table.bin"], check=True)
            sp.run([exe, "index"], cwd=dest, check=True)
        print("ready", n, flush=True)
        checks = []
        for trial, op, changes, state, public in workload(n, rounds):
            sql = sql_for(op, changes)
            order = rotate(METHODS, trial+OPS.index(op)*2)
            for pos,e in enumerate(order):
                if e == "pg":
                    ns = db.timed(sql)["ns"]
                elif e == "duck":
                    t = perf_counter_ns()
                    changed = duck.execute(sql).fetchall()
                    ns = perf_counter_ns()-t
                    eq(changed, [(32,)])
                else:
                    ns = commit(exe, root/e, changes)
                if ns <= 0:
                    raise ValueError((n,trial,e,ns))
                rows.append(dict(n=n,trial=trial,op=op,engine=e,position=pos,ns=ns,
                                 published=len(public),keys=len(changes)))
            if op == "delete" and trial % 20 == 19:
                print("round", n, trial, flush=True)
            if op == "delete" and trial in (-1, rounds//2-1, rounds-1):
                for e in METHODS[:4]:
                    validate(exe, root/e, n, e.startswith("column"), e.endswith("index"), state)
                verify_sql(db, duck, state, public, n)
                checks.append(dict(trial=trial,touched=len(state),published=len(public),
                                   deleted=sum(v[0]==2 for v in state.values())))
                print("verified", n, checks[-1], flush=True)
        with (out/f"{n}.csv").open("w",newline="") as f:
            w=csv.DictWriter(f, rows[0].keys())
            w.writeheader()
            w.writerows(rows)
        (out/f"{n}.json").write_text(json.dumps(checks,indent=2)+"\n")
        for op in OPS:
            print(n, op, *[round(statistics.median(x['ns'] for x in rows if x['engine']==e
                  and x['op']==op and x['trial']>=0)/1e6,4) for e in METHODS],flush=True)


if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("sdk",type=Path)
    p.add_argument("--sizes",type=int,nargs="+",default=SIZES)
    p.add_argument("--rounds",type=int,default=120)
    p.add_argument("--out",type=Path,default=ROOT/"out/mutations")
    args=p.parse_args()
    if args.rounds < 1 or args.rounds > 120 or not set(args.sizes).issubset(SIZES):
        p.error("choose 1..120 rounds and standard sizes")
    args.out.mkdir(parents=True,exist_ok=True)
    with test_binary(args.sdk, False) as build:
        for size in args.sizes:
            measure(build/"release/table-probe", size, args.rounds, args.out)
