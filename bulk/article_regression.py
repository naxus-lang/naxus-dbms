"""Scale articles-v1, compare both plans and time repeated mixed requests."""
import argparse
import json
from pathlib import Path
import re
from statistics import median
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from check_articles import DDL, MAX, Native, ROOT, cluster, pack, pg_copy, request, require, row, sql_query, transaction

sys.path.insert(0, str(ROOT.parent/"benchmarks"))
from datasets.articles import BODY, SIZES


def load_pg(db, n, indexed):
    body = BODY.encode()
    db.sql(DDL+f"""; INSERT INTO articles SELECT i,(i%1000=0)::int,i%97,0,
        decode('{body.hex()}','hex') FROM generate_series(1,{n}) AS i; ANALYZE articles""")
    if indexed:
        db.sql("CREATE INDEX public_ids ON articles(id) WHERE published=1; ANALYZE articles")


def load(db, nx, n, indexed):
    load_pg(db, n, indexed)
    load_native(nx, n, indexed)


def load_native(nx, n, indexed=True, *, paired=False):
    body = BODY.encode()
    command = "article-load-paired" if paired else ("article-load" if indexed else "article-load-plain")
    with sp.Popen([nx.exe, command], cwd=nx.root, stdin=sp.PIPE, stderr=sp.PIPE) as p:
        p.stdin.write(pack([])[:-2])
        for start in range(1, n+1, 10000):
            rows = (row(i, int(i%1000 == 0), i%97, 0, body) for i in range(start, start+10000))
            p.stdin.write(pack(rows)[19:-2])
        _, log = p.communicate(b"\xff\xff", timeout=180)
        require(p.returncode == 0 and json.loads(log)["rows"] == n, log)


def timed_copy(db, query):
    with db.log.open("rb") as log:
        log.seek(0, 2)
        start = perf_counter_ns()
        data = pg_copy(db, sql_query(*query))
        wall = perf_counter_ns()-start
        durations = re.findall(rb"duration: ([0-9.]+) ms +statement: COPY", log.read())
        require(len(durations) == 1, durations)
        return data, round(float(durations[0])*1e6), wall


def trial(db, nx, n, indexed):
    load(db, nx, n, indexed)
    print(n, "loaded", flush=True)
    broad = (1, MAX, 1, 0)
    v, before = nx.compare(db, broad)
    samples = []
    for j in range(12):
        # Promote one draft, delete a published row, insert a new article.
        i = (j+1)*1000
        score = 96-j
        changes = transaction(v, (6, [row(n+j+1, 1, score, 0, b"new")]),
                              (7, [row(i-1, 1, score, 1, b"edit")]), (8, [(struct.pack(">I", i), b"")]))
        sql = f"""BEGIN; INSERT INTO articles VALUES ({n+j+1},1,{score},0,'new');
           UPDATE articles SET published=1,score={score},revision=1,body='edit' WHERE id={i-1};
           DELETE FROM articles WHERE id={i}; COMMIT"""
        if j%2:
            pg = db.timed(sql)
        start = perf_counter_ns()
        _, log = nx.run("article-apply", changes)
        wall = perf_counter_ns()-start
        if not j%2:
            pg = db.timed(sql)
        require(log[-1]["committed"] == v[1]+1, log)
        v = log[-1]["token"], log[-1]["committed"]
        samples.append(dict(op="commit", nx_wall=wall, pg_wall=pg["wall_ns"], pg_ns=pg["ns"],
                            exec_ns=log[-1]["transaction_ns"]))
        query = (i-999, i+1000, 1, 40)
        if j%2:
            want, ns, pg_wall = timed_copy(db, query)
        start = perf_counter_ns()
        version, data, log = nx.view(request(0, *query))
        wall = perf_counter_ns()-start
        if not j%2:
            want, ns, pg_wall = timed_copy(db, query)
        require(version == v and data == want, (v, log))
        if indexed:
            require(log[-2]["plan"] == "public" and log[-2]["bodies"] == log[-1]["rows"], log)
        else:
            require(log[-2]["visited"] == 1999, log)
        samples.append(dict(op="range", nx_wall=wall, pg_wall=pg_wall, pg_ns=ns, **log[-2]))
    _, after = nx.compare(db, (900, 12500, 1, 40))
    _, final = nx.compare(db, broad)
    # Include drafts around the edits and check the appended IDs separately.
    for q in ((1, 12001, 2, 0), (n, n+12, 2, 0)):
        require(nx.view(request(2, *q))[1] == pg_copy(db, sql_query(*q)), q)
    explain = json.loads(db.sql("EXPLAIN (FORMAT JSON) "+sql_query(*query)))
    return dict(rows=n, indexed=indexed, pg_plan=explain, before=before, bounded=after, final=final, samples=samples,
                nx_bytes=sum(p.stat().st_size for p in nx.root.iterdir() if p.is_file()),
                pg_bytes=int(db.sql("SELECT pg_total_relation_size('articles')")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", nargs="+", type=int, choices=SIZES, default=SIZES)
    parser.add_argument("--indexed", action="store_true", help="enable the public ID index on both engines")
    args = parser.parse_args()
    dest = ROOT/("out/articles-indexed" if args.indexed else "out/articles")
    dest.mkdir(parents=True, exist_ok=True)
    failed = []
    for n in args.sizes:
        with cluster() as db, TemporaryDirectory() as root:
            result = trial(db, Native(Path(root)), n, args.indexed)
        (dest/f"{n}.json").write_text(json.dumps(result, indent=2)+"\n")
        for op in ("commit", "range"):
            samples = [x for x in result["samples"] if x["op"] == op]
            for a, b in [("nx_wall", "pg_wall"), ("exec_ns", "pg_ns")]:
                left, right = (median(x[k] for x in samples) for k in (a, b))
                print(n, op, a, left, b, right, flush=True)
                if left > right:
                    failed.append((n, op, a))
    if failed:
        raise SystemExit(f"slower than PostgreSQL: {failed}")


if __name__ == "__main__":
    main()
