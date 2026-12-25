"""Rotate Naxus row and column files, local PostgreSQL and embedded DuckDB."""
import argparse
from collections import Counter
from contextlib import ExitStack
import csv
import json
import os
from pathlib import Path
import platform
import re
from statistics import median
import sys
from time import perf_counter_ns

import duckdb
from check import ROOT, TASKS, NAMES, create, eq, expected, fields, keys, reader, verify

sys.path.insert(0, str(ROOT.parents[2]/"tests/fixtures"))
from cluster import cluster

ENGINES = ("row", "column", "pg", "duck")
SIZES = (100_000, 1_000_000, 10_000_000)
BODY = "repeat('x',504) || lpad(cast(id as varchar),8,'0')"
EXPRS = ["id", "id % 97", "case when id % 1000=0 then 1 else 0 end",
         *(f"(id * {c*17+1} + {c}) % 100003" for c in range(3, 8))]


def setup(sql, engine, n, wide, published=None):
    exprs = EXPRS.copy()
    if published is not None:
        exprs[2] = published
    cols = [x+" integer not null" for x in NAMES]
    if wide:
        cols.append("body varchar not null")
    sql("create table articles (" + ",".join(cols) + ")")
    values = ",".join(exprs + ([BODY] if wide else []))
    sql(f"insert into articles select {values} from "
        f"(select cast(i as integer) id from generate_series(1,{n}) s(i)) a")
    sql("alter table articles add primary key(id)")
    if engine == "pg":
        sql("create index article_stats on articles(published, score, id)")
        sql("vacuum (analyze, freeze) articles")
        sql("checkpoint")
    else:
        sql("analyze articles")
        sql("checkpoint")
    checks = [f"{name} <> ({expr})" for name, expr in zip(NAMES[1:], exprs[1:])]
    if wide:
        checks.append(f"body <> ({BODY})")
    checks.append(f"id < 1 or id > {n}")
    query = "select count(*), count(*) filter (where " + " or ".join(checks) + ") from articles"
    actual = sql(query)
    eq(actual if engine == "pg" else actual.fetchall(), f"{n}|0" if engine == "pg" else [(n, 0)])


def statement(n, task, seed):
    if task == "groups":
        return ("select score, count(*), sum(published), sum(id) from articles "
                "group by score order by score")
    if task in ("points", "update"):
        where = " where id in (" + ",".join(map(str, keys(n, seed))) + ")"
        if task == "points":
            return "select sum(" + "+".join(NAMES) + ") from articles" + where
        return "update articles set " + ",".join(f"{c}={c}+1" for c in NAMES[3:]) + where
    query = "select sum(score) from articles"
    if task == "public":
        query += " where published=1"
    if task == "span":
        first = seed % (n-999) + 1
        query += f" where id between {first} and {first+999}"
    return query


def flatten(task, rows):
    if task == "groups":
        eq([r[0] for r in rows], list(range(97)))
        return [v for r in rows for v in r[1:]]
    return [v for r in rows for v in r]


def pg_query(db, task, query):
    # Use the server log like tests/fixtures/cluster.py. psql startup is outside the timer.
    with db.log.open("rb") as f:
        f.seek(0, 2)
        raw = db.sql("/*tableprobe*/ " + query)
        log = f.read()
    matches = re.findall(rb"duration:\s*([\d.]+) ms\s+statement: /\*tableprobe\*/", log)
    if len(matches) != 1:
        raise RuntimeError(log[-300:])
    rows = [list(map(int, row.split("|"))) for row in raw.splitlines()]
    # Quiet psql omits the UPDATE tag. Check changed keys and values independently.
    return round(float(matches[0])*1e6), flatten(task, rows)


def duck_query(duck, task, sql):
    start = perf_counter_ns()
    rows = duck.execute(sql).fetchall()
    return perf_counter_ns()-start, flatten(task, rows)


def check_sql(db, duck, changes, wide):
    ids = sorted(changes)
    for offset in range(0, len(ids), 1000):
        chunk = ids[offset:offset+1000]
        sql = ("select * from articles where id in (" + ",".join(map(str, chunk)) +
               ") order by id")
        want = [tuple(fields(i, changes[i]) + (["x"*504+f"{i:08}"] if wide else []))
                for i in chunk]
        pg = [r.split("|") for r in db.sql(sql).splitlines()]
        eq([tuple([*map(int, r[:8]), *r[8:]]) for r in pg], want)
        eq(duck.execute(sql).fetchall(), want)


def plans(db, duck, n):
    result = {}
    for t in TASKS:
        sql = statement(n, t, 1234)
        result[t] = {"pg": db.sql("explain " + sql),
                     "duck": duck.execute("explain " + sql).fetchall()[0][1]}
    return result


def measure(n, wide, repeats, output):
    print("start", n, wide, flush=True)
    tag = f"{n}-{wide}"
    samples = []
    with cluster() as db, ExitStack() as stack:
        root = db.root
        file = root/"analytics.duckdb"
        duck = stack.enter_context(duckdb.connect(str(file), config={
            "threads": "1", "memory_limit": "2GB"}))
        setup(db.sql, "pg", n, wide)
        setup(duck.execute, "duck", n, wide)
        meta = dict(n=n, wide=wide, os=platform.platform(), page_size=os.sysconf("SC_PAGE_SIZE"),
                    pg=db.sql("select version()"), duck=duckdb.__version__,
                    plans=plans(db, duck, n), sizes=dict(duck=file.stat().st_size,
                    pg=int(db.sql("select pg_total_relation_size('articles')"))))
        queries = {}
        for name in ENGINES[:2]:
            path = root/name
            create(path, n, wide, name == "column")
            meta["sizes"][name] = (path/"table.bin").stat().st_size
            queries[name] = stack.enter_context(reader(path))
        print("ready", tag, meta["sizes"], flush=True)
        changes = Counter()
        # Keep the write batches last, so all reads see the initial data.
        for phase in (TASKS[:-1], TASKS[-1:]):
            for r in range(-2, repeats):
                seed = ((r+2)*37271+1234) % n
                order = phase[r % len(phase):] + phase[:r % len(phase)]
                for task in order:
                    sql = statement(n, task, seed)
                    want = expected(n, task, seed)
                    if task == "update":
                        changes.update(keys(n, seed))
                    # Two directions, four starting positions in each eight rounds.
                    rotate = (r + TASKS.index(task)) % 4
                    engines = ENGINES[rotate:] + ENGINES[:rotate]
                    if r % 8 >= 4:
                        engines = engines[::-1]
                    for pos, name in enumerate(engines):
                        if name == "pg":
                            ns, value = pg_query(db, task, sql)
                        elif name == "duck":
                            ns, value = duck_query(duck, task, sql)
                        else:
                            ns, value = queries[name](task, seed)
                        eq(value, [] if name == "pg" and task == "update" else want)
                        if ns <= 0:
                            raise ValueError(ns)
                        samples.append(dict(n=n, wide=wide, task=task, trial=r, seed=seed,
                                            position=pos, engine=name, ns=ns))
                if r == 0 or r == repeats-1:
                    print("round", tag, phase[0], r, flush=True)
        check_sql(db, duck, changes, wide)
        stack.close()
        for name in ENGINES[:2]:
            verify(root/name, n, wide, name == "column", changes)
        with (output/(tag+".csv")).open("w", newline="") as f:
            writer = csv.DictWriter(f, samples[0].keys())
            writer.writeheader()
            writer.writerows(samples)
        (output/(tag+".json")).write_text(json.dumps(meta, indent=2)+"\n")
        for t in TASKS:
            print(tag, t, *(round(median(s["ns"] for s in samples if s["trial"] >= 0 and
                  s["engine"] == e and s["task"] == t)/1e6, 5) for e in ENGINES), flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--sizes", type=int, nargs="+", default=SIZES)
    p.add_argument("--repeats", type=int, default=8)
    p.add_argument("--out", type=Path, default=ROOT/"out/results")
    args = p.parse_args()
    if args.repeats < 1 or not all(1024 <= n <= 10_000_000 and n % 7919 for n in args.sizes):
        p.error("use positive repetitions and 1024..10000000 rows coprime with 7919")
    args.out.mkdir(parents=True, exist_ok=True)
    for size in args.sizes:
        for body in (0, 1):
            measure(size, body, args.repeats, args.out)
