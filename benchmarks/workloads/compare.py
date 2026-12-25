"""Native ordered bulk build, restart and indexed reads, including binary output."""
import argparse
import json
from pathlib import Path
import random
import struct
import subprocess as sp
import time

from tests.fixtures.cluster import cluster

HERE = Path(__file__).resolve().parents[2]
EXE = HERE/"out/release/kv-bulk"
SIZES = (100_000, 1_000_000, 10_000_000)
ORDERS = (("nx", "pg"), ("pg", "nx")) * 2
LAYOUTS = (("nx","split","pg"), ("pg","split","nx"))
HEADER = b"PGCOPY\n\xff\r\n\0" + bytes(8)
END = b"\xff\xff"
VALUE = b"x"*512
REPEATS = 5


def rows(file, ranges):
    with file.open("wb") as f:
        f.write(HEADER)
        for lo, hi in ranges:
            for i in range(lo, hi+1):
                f.write(struct.pack(">HIQI", 2, 8, i, 512) + VALUE)
        f.write(END)


def inputs(root, n):
    rows(root/"src", [(1, n)])
    rows(root/"extra", [(n+1, n+1000)])
    rng = random.Random(2904)
    pts = [1, 30, 31, 3840, 3841, n, 0, n+1] + rng.sample(range(1, n+1), 1016)
    starts = [1, n-999, 3500, min(8_018_800, n//2)] + rng.sample(range(1, n-998), 28)
    for name, bounds in [("point", [(i, i) for i in pts]),
                         ("span", [(i, i+999) for i in starts])]:
        with (root/name).open("wb") as f:
            f.write(HEADER)
            for lo, hi in bounds:
                f.write(struct.pack(">HIQIQ", 2, 8, lo, 8, hi))
            f.write(END)
        rows(root/(name+".ref"), ((lo, hi) for lo, hi in bounds if lo and hi <= n))


def identical(a, b):
    with a.open("rb") as x, b.open("rb") as y:
        while True:
            block = x.read(1024*1024)
            if block != y.read(1024*1024):
                raise ValueError(f"binary COPY mismatch near {x.tell()} in {a.name}")
            if not block:
                return


def native(root, name, output, split=False):
    mode = "select" if name in ("point", "span") else name
    if split and name == "load":
        mode = "load-split"
    input_name = {"load": "src", "scan": "src", "append": "extra"}.get(name, name)
    with (root/input_name).open("rb") as src, output.open("wb") as dst:
        start = time.perf_counter_ns()
        p = sp.run([EXE, mode], cwd=root, stdin=src, stdout=dst, stderr=sp.PIPE, check=True)
        wall = time.perf_counter_ns() - start
    return dict(json.loads(p.stderr), wall_ns=wall)


def prepare(db, name):
    if name == "scan":
        return "SELECT k,v FROM kv ORDER BY k"
    # Stage the request list outside the clock. One ordered lateral index
    # probe per request, preserving duplicates, missing keys and overlaps.
    db.sql(f"CREATE TABLE {name}(id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
           f" lo bytea, hi bytea); COPY {name}(lo, hi) FROM '{db.root/name}' (FORMAT binary);"
           f" ANALYZE {name}")
    cond = "k=q.lo" if name == "point" else "k>=q.lo AND k<=q.hi"
    return (f"SELECT t.k,t.v FROM {name} q CROSS JOIN LATERAL "
            f"(SELECT k,v FROM kv WHERE {cond} ORDER BY k OFFSET 0) t ORDER BY q.id,t.k")


def stored_bytes(root):
    head = root/"tree.nxb"
    nodes, = root.glob("nodes.*")
    return head.stat().st_size + nodes.stat().st_size


def trial(db, n, engine, run):
    root = db.root
    output = root/"output"
    src = root/"src"
    pg = engine == "pg"
    result = dict(engine=engine, n=n, run=run)
    if pg:
        db.sql("CHECKPOINT")
        lsn = db.sql("SELECT pg_current_wal_insert_lsn()")
    with src.open("rb") as f:
        while f.read(1024*1024):
            pass
    if pg:
        result["load"] = db.timed(
            f"BEGIN; CREATE TABLE kv(k bytea NOT NULL,v bytea NOT NULL); "
            f"COPY kv FROM '{src}' (FORMAT binary); ALTER TABLE kv ADD PRIMARY KEY(k); COMMIT;")
        result["wal"] = int(db.sql(f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{lsn}')"))
        result["checkpoint"] = db.timed("CHECKPOINT")
        result["analyze"] = db.timed("ANALYZE kv")
        result["bytes"] = int(db.sql("SELECT pg_total_relation_size('kv')"))
        result["index"] = int(db.sql("SELECT pg_relation_size('kv_pkey')"))
        db.ctl("-m", "fast", "restart")
    else:
        result["load"] = native(root, "load", output, split=engine=="split")
        output.unlink()
        result["bytes"] = stored_bytes(root)
        if result["load"]["rows"] != n or result["bytes"] != result["load"]["bytes"]:
            raise ValueError(result)
    print(n, run, engine, "load ms", result["load"]["ns"]/1e6, "bytes", result["bytes"], flush=True)
    for name in ("scan", "point", "span"):
        ref = src if name == "scan" else root/(name+".ref")
        if pg:
            query = prepare(db, name)
            result[name+"_plan"] = db.sql("EXPLAIN (COSTS OFF) " + query)
        samples = []
        for i in range(1 if name == "scan" else REPEATS+1):
            if pg:
                sample = db.timed(f"COPY ({query}) TO '{output}' (FORMAT binary)")
            else:
                sample = native(root, name, output)
                if sample["rows"]*530 + 21 != ref.stat().st_size:
                    raise ValueError(sample)
            identical(ref, output)
            output.unlink()
            samples.append(sample)
        result[name] = samples
        print(n, run, engine, name, "verified", len(samples), flush=True)
    # Same extra batch after all measurements on the original size.
    extra = root/"extra"
    more = extra.read_bytes()
    if pg:
        result["append"] = db.timed(f"BEGIN; COPY kv FROM '{extra}' (FORMAT binary); COMMIT;")
        result["after_bytes"] = int(db.sql("SELECT pg_total_relation_size('kv')"))
        db.ctl("-m", "fast", "restart")
        db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{output}' (FORMAT binary)")
    else:
        result["append"] = native(root, "append", output)
        result["after_bytes"] = stored_bytes(root)
        after = native(root, "scan", output)
        if after["bytes"] != result["after_bytes"] or after["rows"] != n+1000:
            raise ValueError(after)
    with src.open("r+b") as f:
        f.seek(-2, 2)
        f.write(more[len(HEADER):])
        f.flush()
        identical(src, output)
        f.seek(n*530+len(HEADER))
        f.write(END)
        f.truncate()
    output.unlink()
    result["verified_after_append"] = n+1000
    print(n, run, engine, "append ms", result["append"]["ns"]/1e6, "verified", n+1000, flush=True)
    if pg:
        db.sql("DROP TABLE kv, point, span")
    else:
        (root/"tree.nxb").unlink()
        nodes, = root.glob("nodes.*")
        nodes.unlink()
    return result


def run(smoke, layouts=False):
    orders = LAYOUTS if layouts else ORDERS
    target = HERE/"out"/(("layouts-" if layouts else "")+
                         ("smoke.jsonl" if smoke else "comparison.jsonl"))
    with cluster() as db, target.open("w") as f:
        print(json.dumps(dict(postgres=db.sql("SELECT version()"))), file=f, flush=True)
        for n in SIZES[:1] if smoke else SIZES:
            inputs(db.root, n)
            for index, order in enumerate(orders[:1] if smoke else orders, 1):
                for engine in order:
                    data = trial(db, n, engine, index)
                    print(json.dumps(data), file=f, flush=True)
    print(target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--layouts", action="store_true", help="compare both layouts with PostgreSQL")
    args = parser.parse_args()
    run(args.smoke, args.layouts)
