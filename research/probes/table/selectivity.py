"""Single requests at five selectivities. Wide fixtures, two independent scans."""
import argparse
from contextlib import ExitStack
import csv
import json
import mmap
from pathlib import Path
from statistics import median
import struct
import subprocess as sp
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from check import EXE, ROOT, create, eq, reader
from compare import SIZES, cluster, duckdb, setup, statement
from public_probe import LAYOUTS, prepared_pg, rotate

RATES = (1, 10, 100, 500, 900)  # per thousand
METHODS = ("row_scan", "column_scan", "row", "column", "pg", "duck")


def total(n, rate):
    # Every 97,000 rows the joint score and publication pattern repeats.
    def subtotal(limit):
        return sum(i % 97 for i in range(1, limit+1) if i*613 % 1000 < rate)
    periods, rem = divmod(n, 97000)
    return periods*subtotal(97000)+subtotal(rem)


def fixture(path, n, rate, col):
    # Offline fixture preparation only. There are no other open handles.
    # Remove any previous tail before changing the low byte of the int32 flag.
    if not path.exists():
        create(path, n, 1, col)
    base = 4096+548*n
    with (path/"table.bin").open("r+b") as f:
        f.truncate(base)
        pattern = bytes(int(i*613 % 1000 < rate) for i in range(1, 1001))
        start, stride = (4096+8*n, 4) if col else (4096+8, 544)
        with mmap.mmap(f.fileno(), 0) as buf:
            buf[start:start+stride*n:stride] = pattern * (n//1000)
            buf.flush()
    start = perf_counter_ns()
    sp.run([EXE, "index"], cwd=path, check=True)
    elapsed = perf_counter_ns()-start
    eq((path/"table.bin").stat().st_size-base, n//1000*rate*8+16)
    # Check every stored ID and score in order without materializing millions of pairs.
    with (path/"table.bin").open("rb") as f:
        f.seek(base)
        for block in range(0, n, 100000):
            ids = range(block+1, min(n, block+100000)+1)
            want = [(i, i % 97) for i in ids if i*613 % 1000 < rate]
            eq(list(struct.iter_unpack("<II", f.read(8*len(want)))), want)
        eq(len(f.read()), 16)
    return elapsed


def measure(root, n, rate, rounds, output):
    print("start", n, rate, flush=True)
    sql = statement(n, "public", 0)
    want = total(n, rate)
    expr = f"case when (cast(id as bigint)*613)%1000 < {rate} then 1 else 0 end"
    obs = []
    with cluster() as db, ExitStack() as stack:
        duck = stack.enter_context(duckdb.connect(str(db.root/"analytics.duckdb"),
                                                   config={"threads":"1", "memory_limit":"2GB"}))
        setup(db.sql, "pg", n, 1, expr)
        setup(duck.execute, "duck", n, 1, expr)
        db.sql("create index article_public on articles(id) include(score) where published=1")
        duck.execute("create index article_public on articles(published)")
        for execute in (db.sql, duck.execute):
            execute("analyze articles")
            execute("checkpoint")
        query = "select count(*), sum(score) from articles where published=1"
        eq(db.sql(query), f"{n//1000*rate}|{want}")
        eq(duck.execute(query).fetchone(), (n//1000*rate, want))
        meta = dict(pg=json.loads(db.sql("explain (analyze, timing off, buffers, format json) "+sql)),
                    duck=duck.execute("explain analyze "+sql).fetchall()[0][1],
                    pg_index=int(db.sql("select pg_relation_size('article_public')")))
        native = {}
        for name in LAYOUTS:
            meta[name] = fixture(root/name, n, rate, name=="column")
            native[name] = stack.enter_context(reader(root/name))
        pg = stack.enter_context(prepared_pg(db, sql))
        duck.execute("prepare published_total as "+sql)
        for r in range(-3, rounds):
            for pos, e in enumerate(rotate(METHODS, r)):
                internal = None
                name = e.split("_")[0]
                task = "public-scan" if e.endswith("_scan") else "public"
                start = perf_counter_ns()
                if e == "pg":
                    value = pg()
                elif e == "duck":
                    value = duck.execute("execute published_total").fetchone()[0]
                else:
                    internal, (value,) = native[name](task, 0)
                elapsed = perf_counter_ns()-start
                eq(value, want)
                obs.append(dict(n=n, permille=rate, trial=r, engine=e, position=pos,
                                sum=value, ns=elapsed, internal=internal))
        # Check whether repetition artificially helped the sparse-index result.
        if rate == 1:
            for name in LAYOUTS:
                batch = []
                for _ in range(rounds):
                    ns, (value,) = native[name]("public-repeat", 256)
                    eq(value, want*256)
                    batch.append(ns)
                meta[name+"_256"] = batch
        tag = output/f"{n}-{rate}"
        with tag.with_suffix(".csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, obs[0].keys())
            writer.writeheader()
            writer.writerows(obs)
        tag.with_suffix(".json").write_text(json.dumps(meta, indent=2)+"\n")
        print(n, rate, *[round(median(x['ns'] for x in obs if x['trial'] >= 0 and
                          x['engine']==e)/1000, 3) for e in METHODS], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--sizes", nargs="+", type=int, default=SIZES)
    p.add_argument("--rates", nargs="+", type=int, default=RATES)
    p.add_argument("--rounds", type=int, default=12)
    p.add_argument("--out", type=Path, default=ROOT/"out/selectivity")
    args = p.parse_args()
    if not all(10000 <= n <= 10_000_000 and n%1000 == 0 for n in args.sizes):
        p.error("use 10000..10000000 rows in multiples of 1000")
    if args.rounds < 1 or any(r not in RATES for r in args.rates):
        p.error("invalid repetition count or rate")
    args.out.mkdir(parents=True, exist_ok=True)
    for n in args.sizes:
        with TemporaryDirectory(dir="/private/tmp") as d:
            for rate in args.rates:
                measure(Path(d), n, rate, args.rounds, args.out)
