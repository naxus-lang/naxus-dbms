"""Measure a partial covering index, full scans, and two SQL configurations."""
import argparse
from contextlib import contextmanager, ExitStack
import csv
import json
from pathlib import Path
import platform
import select
from statistics import median
import subprocess as sp
from time import perf_counter_ns

from check import EXE, ROOT, create, eq, expected, read_index, reader
from compare import SIZES, cluster, duckdb, duck_query, pg_query, setup, statement

BATCH = 256
WARMUP = 4
LAYOUTS = ("row", "column")
INTERNAL = ("row_scan", "column_scan", "row_index", "column_index", "pg", "duck")
CLIENT = ("row", "column", "pg", "duck")


@contextmanager
def prepared_pg(db, sql):
    """One local psql session. Connection and PREPARE are outside the clock."""
    cmd = [db.bin/"psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", db.root,
           "-p", "55439", "-d", "postgres", "-U", "nxbench"]
    with sp.Popen(cmd, env=db.env, stdin=sp.PIPE, stdout=sp.PIPE, bufsize=0) as proc:
        def query():
            proc.stdin.write(b"execute published_total;\n")
            if not select.select([proc.stdout], [], [], 30)[0]:
                raise TimeoutError("psql did not return the prepared sum")
            return int(proc.stdout.readline())

        try:
            proc.stdin.write(f"prepare published_total as {sql};\n".encode())
            yield query
        finally:
            proc.stdin.close()
            eq(proc.wait(timeout=30), 0)


def prepare_naxus(root, n, wide, name, meta):
    path = root/name
    create(path, n, wide, name == "column")
    before = (path/"table.bin").stat().st_size
    with reader(path) as run:
        eq(run("public", 0)[1], expected(n, "public", 0))
    t = perf_counter_ns()
    sp.run([EXE, "index"], cwd=path, check=True)
    build = perf_counter_ns()-t
    added = (path/"table.bin").stat().st_size-before
    pairs = read_index(path, n, wide)
    eq(pairs, [(i, i % 97) for i in range(1000, n+1, 1000)])
    eq(added, 8*len(pairs)+16)
    meta[name] = dict(build_ns=build, base_bytes=before, extra_bytes=added, entries=len(pairs))


def rotate(engines, r):
    k = r % len(engines)
    order = engines[k:] + engines[:k]
    return order[::-1] if (r//len(engines)) % 2 else order


def run_phase(db, duck, native, n, wide, phase, meta, repeats):
    sql = statement(n, "public", 0)
    want, = expected(n, "public", 0)
    if phase == "extra":
        db.sql("create index article_public on articles(id) include(score) where published=1")
        db.sql("analyze articles")
        duck.execute("create index article_public on articles(published)")
        duck.execute("analyze articles")
        db.sql("checkpoint")
        duck.execute("checkpoint")
    meta[phase] = dict(
        pg=db.sql("explain (analyze, timing off, buffers, format json) "+sql),
        duck=duck.execute("explain analyze "+sql).fetchall()[0][1],
        pg_bytes=int(db.sql("select pg_total_relation_size('articles')")),
        duck_bytes=(db.root/"analytics.duckdb").stat().st_size)
    if phase == "extra":
        meta[phase]["partial_bytes"] = int(db.sql("select pg_relation_size('article_public')"))
    duck.execute("prepare published_total as " + sql)
    data = []
    with prepared_pg(db, sql) as prepared:
        eq(prepared(), want)
        eq(duck.execute("execute published_total").fetchone(), (want,))
        for r in range(-WARMUP, repeats):
            for timer, engines in (("internal", INTERNAL), ("client", CLIENT)):
                for pos, e in enumerate(rotate(engines, r)):
                    iterations = 1
                    if timer == "client":
                        start = perf_counter_ns()
                        if e == "pg":
                            value = prepared()
                        elif e == "duck":
                            value = duck.execute("execute published_total").fetchone()[0]
                        else:
                            value = native[e]("public", 0)[1][0]
                        ns = perf_counter_ns()-start
                    elif e == "pg":
                        ns, (value,) = pg_query(db, "public", sql)
                    elif e == "duck":
                        ns, (value,) = duck_query(duck, "public", sql)
                    else:
                        name, method = e.split("_")
                        if method == "index":
                            iterations = BATCH
                            ns, (value,) = native[name]("public-repeat", iterations)
                        else:
                            ns, (value,) = native[name]("public-scan", 0)
                    eq(value, want * iterations)
                    if ns <= 0:
                        raise ValueError((timer, e, ns))
                    data.append(dict(n=n, wide=wide, phase=phase, timer=timer, trial=r,
                                     pos=pos, engine=e, ns=ns, calls=iterations, result=value))
    duck.execute("deallocate published_total")
    for timer, engines in (("internal", INTERNAL), ("client", CLIENT)):
        print(n, wide, phase, timer, "us", *(round(median(
              x['ns']/x['calls']/1000 for x in data if x['trial'] >= 0 and
              x['timer'] == timer and x['engine'] == e), 4) for e in engines), flush=True)
    return data


def measure(n, wide, repeats, output):
    print("start", n, wide, flush=True)
    with cluster() as db, ExitStack() as stack:
        duck = stack.enter_context(duckdb.connect(str(db.root/"analytics.duckdb"),
                                                   config={"threads":"1","memory_limit":"2GB"}))
        setup(db.sql, "pg", n, wide)
        setup(duck.execute, "duck", n, wide)
        for sql in (db.sql, lambda q: "|".join(map(str, duck.execute(q).fetchone()))):
            eq(sql("select count(*), sum(score) from articles where published=1"),
               f"{n//1000}|{expected(n, 'public', 0)[0]}")
        meta = dict(n=n, wide=wide, system=platform.platform(), pg=db.sql("select version()"),
                    duck=duckdb.__version__)
        native = {}
        for name in LAYOUTS:
            prepare_naxus(db.root, n, wide, name, meta)
            native[name] = stack.enter_context(reader(db.root/name))
            print(name, meta[name], flush=True)
        data = []
        for phase in ("base", "extra"):
            data.extend(run_phase(db, duck, native, n, wide, phase, meta, repeats))
        tag = output/f"{n}-{wide}"
        with tag.with_suffix(".csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, data[0].keys())
            writer.writeheader()
            writer.writerows(data)
        tag.with_suffix(".json").write_text(json.dumps(meta, indent=2)+"\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--sizes", type=int, nargs="+", default=SIZES)
    p.add_argument("--repeats", type=int, default=24)
    p.add_argument("--out", type=Path, default=ROOT/"out/public")
    args = p.parse_args()
    if args.repeats < 1 or not all(1024 <= n <= 10_000_000 for n in args.sizes):
        p.error("positive repetitions and 1024..10000000 rows required")
    args.out.mkdir(parents=True, exist_ok=True)
    for size in args.sizes:
        for wide in (0, 1):
            measure(size, wide, args.repeats, args.out)
