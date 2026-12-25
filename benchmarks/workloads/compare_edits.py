"""Synchronous mutations of existing multilevel trees vs a native PostgreSQL."""
import argparse
import json
from pathlib import Path
import random
import struct
import subprocess as sp
import time

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare import EXE, HEADER, END, VALUE, SIZES, stored_bytes

ROOT = Path(__file__).resolve().parents[2]
OPS = ("insert", "update", "delete")
SHAPES = ("spread", "local")
ENGINES = ("nx", "pg")
COMPARISON = ("nx", "reuse", "pg")
BATCH = 1000
REPS = 4
SINGLES = 50
SERIES = 50
WIRE = struct.Struct(">HIQI")
ROW_SIZE = WIRE.size + len(VALUE)


def wire(rows):
    return HEADER + b"".join(WIRE.pack(2, 8, k, len(v))+v for k, v in rows) + END


def base(src, n):
    with src.open("wb") as f:
        f.write(HEADER)
        for i in range(1, n+1):
            f.write(WIRE.pack(2, 8, i*2, len(VALUE))+VALUE)
        f.write(END)


def operations(n, op, run):
    # Disjoint positions across the eight batches. Reverse the order on
    # the second build. Only the first spread batch forces edge positions.
    rng = random.Random(29500+run)
    starts = [n*i//5 - BATCH//2 for i in range(1, REPS+1)]
    used = {j for start in starts for j in range(start, start+BATCH)}
    omit = {1, n//2, n}
    used.update(omit)
    for rep in range(REPS):
        spread = [1, n//2, n] if rep == 0 else []
        while len(spread) < BATCH:
            i = rng.randint(1, n)
            if i not in used:
                used.add(i)
                spread.append(i)
        local = list(range(starts[rep], starts[rep]+BATCH))
        order = SHAPES if (rep+run)%2 else SHAPES[::-1]
        for shape in order:
            indexes = spread if shape == "spread" else local
            rng.shuffle(indexes)
            keys = [i*2-int(op == "insert") for i in indexes]
            yield rep, shape, keys


def continuous(n, op, run):
    # The first 50,000 positions of a random permutation. No position is
    # revisited, so the final reference is the sorted union of all batches.
    rng = random.Random(49220 + run)
    positions = rng.sample(range(1, n+1), SERIES * BATCH)
    for i in range(SERIES):
        chunk = positions[i*BATCH:(i+1)*BATCH]
        yield i, "spread", [k*2-int(op == "insert") for k in chunk]


def payload(op, keys, undo=False):
    change = dict(insert="delete", update="update", delete="insert")[op] if undo else op
    out = []
    for k in keys:
        v = b"" if change == "delete" else VALUE
        if change != "delete" and not undo:
            # Unique value per key, so a transposition is observable.
            v = struct.pack(">Q", k) + (b"u" if op == "update" else b"i")*504
        out.append((k, v))
    return change, out


def native(d, op, src, output):
    with src.open("rb") as f, output.open("wb") as dst:
        start = time.perf_counter_ns()
        p = sp.run([EXE, op], cwd=d, stdin=f, stdout=dst, stderr=sp.PIPE)
        wall = time.perf_counter_ns()-start
    if p.returncode:
        raise RuntimeError((op, p.returncode, p.stderr[:300]))
    return dict(json.loads(p.stderr), wall_ns=wall)


def sql_for(op):
    # The batch size is known. Give the planner this upper bound without
    # having to sample and ANALYZE the input on every transaction.
    rows = f"(SELECT k,v FROM edits LIMIT {BATCH}) b"
    if op == "update":
        return f"UPDATE kv AS t SET v=b.v FROM {rows} WHERE t.k=b.k"
    return f"DELETE FROM kv AS t USING {rows} WHERE t.k=b.k"


def postgres(db, op, batch):
    # Re-use a private staging relation. Its reset is outside the clock,
    # but reading the exact shared COPY stream is inside it for both engines.
    target = "kv" if op == "insert" else "edits"
    if op != "insert":
        db.sql("TRUNCATE edits")
    sql = f"BEGIN; COPY {target} FROM '{batch}' (FORMAT binary); "
    if op != "insert":
        sql += sql_for(op) + "; "
    return db.timed(sql+"COMMIT;")


def verify_keys(db, pg, output, keys, expected):
    req = db.root/"requests"
    req.write_bytes(wire((k,struct.pack(">Q",k)) for k in sorted(keys)))
    if pg:
        db.sql(f"TRUNCATE probes; COPY probes FROM '{req}' (FORMAT binary); "
               f"COPY (SELECT t.k,t.v FROM kv t JOIN probes b ON t.k=b.k "
               f"ORDER BY t.k) TO '{output}' (FORMAT binary)")
    else:
        native(db.root, "select", req, output)
    if output.read_bytes() != wire(sorted(expected)):
        raise ValueError("point checks failed")
    output.unlink()


def verify_all(src, output, op, changed):
    # Stream unchanged intervals straight from the base file. Model only
    # the final mutation since every preceding batch was reversed and checked.
    with src.open("rb") as orig, output.open("rb") as actual:
        def take(count):
            if count < 0:
                raise ValueError("overlapping input intervals")
            while count:
                k = min(1024*1024, count)
                a = orig.read(k)
                if len(a) != k or a != actual.read(k):
                    raise ValueError(("unchanged interval", orig.tell()))
                count -= k
        take(len(HEADER))
        for key, value in sorted(changed):
            index = (key-1)//2
            take(len(HEADER)+index*ROW_SIZE-orig.tell())
            if op != "insert":
                orig.seek(ROW_SIZE, 1)
            if op != "delete":
                row = WIRE.pack(2,8,key,len(value))+value
                if actual.read(len(row)) != row:
                    raise ValueError(("mutation", key))
        take(src.stat().st_size-orig.tell())
        if actual.read(1):
            raise ValueError("trailing bytes")


def one(db, pg, op, data, batch, output):
    k, v = data[0]
    if pg:
        key = f"'\\x{k:016x}'::bytea"
        value = f"'\\x{v.hex()}'::bytea"
        sql = dict(insert=f"INSERT INTO kv VALUES({key},{value})",
                   update=f"UPDATE kv SET v={value} WHERE k={key}",
                   delete=f"DELETE FROM kv WHERE k={key}")[op]
        return db.timed("BEGIN; "+sql+"; COMMIT;")
    batch.write_bytes(wire(data))
    sample = native(db.root,op,batch,output)
    output.unlink()
    return sample


def points(db, pg, op, n, run, batches):
    # Point requests use the normal primary-key SQL. Keep these positions
    # separate from the timed batches, and verify both directions.
    d = db.root
    output, batch = d/"result", d/"batch"
    avoid = {k for _,_,keys in batches for k in keys}
    rng = random.Random(51900+run)
    keys = []
    while len(keys) < SINGLES:
        k = rng.randint(1,n)*2-int(op == "insert")
        if k not in avoid:
            keys.append(k)
            avoid.add(k)
    samples = []
    before = None if pg else stored_bytes(d)
    for k in keys:
        _, changed = payload(op,[k])
        sample = one(db,pg,op,changed,batch,output)
        if not pg:
            sample["growth"] = sample["bytes"] - before
        samples.append(sample)
        verify_keys(db,pg,output,[k],[] if op == "delete" else changed)
        inverse, original = payload(op,[k],True)
        undo = one(db,pg,inverse,original,batch,output)
        if not pg:
            before = undo["bytes"]
            if undo["rows"] != n:
                raise ValueError(undo)
        verify_keys(db,pg,output,[k],[] if op == "insert" else original)
    return samples


def trial(db, n, op, run, engine, split_values, series=False, observe=None):
    d = db.root
    src, batch, output = d/"base", d/"batch", d/"result"
    pg = engine == "pg"
    record = dict(n=n, op=op, run=run, engine=engine, samples=[])
    if pg:
        db.sql("BEGIN; CREATE TABLE kv(k bytea NOT NULL, v bytea NOT NULL); "
               f"COPY kv FROM '{src}' (FORMAT binary); ALTER TABLE kv ADD PRIMARY KEY(k); COMMIT;")
        db.sql("CREATE UNLOGGED TABLE edits(k bytea, v bytea); "
               "CREATE UNLOGGED TABLE probes(k bytea, hi bytea); ANALYZE kv")
        db.sql("CHECKPOINT")
        record["before"] = int(db.sql("SELECT pg_total_relation_size('kv')"))
    else:
        mode = "load-reuse" if engine == "reuse" else ("load-split" if split_values else "load")
        record["load"] = native(d, mode, src, output)
        output.unlink()
        record["before"] = stored_bytes(d)

    if series:
        batches = list(continuous(n,op,run))
        record["points"] = []
    else:
        batches = list(operations(n,op,run))
        record["points"] = points(db,pg,op,n,run,batches)
    final = []
    delta = dict(insert=BATCH,update=0,delete=-BATCH)[op]
    for at, (rep, shape, keys) in enumerate(batches):
        _, changed = payload(op,keys)
        batch.write_bytes(wire(changed))
        if pg:
            sample = postgres(db, op, batch)
            if op != "insert":
                sample["plan"] = db.sql("EXPLAIN (COSTS OFF) "+sql_for(op))
        else:
            before = stored_bytes(d)
            if observe is None:
                sample = native(d, op, batch, output)
                output.unlink()
            else:
                sample = observe(d, op, batch, at)
            sample["growth"] = sample["bytes"] - before
            if sample["rows"] != n+delta*(at+1 if series else 1):
                raise ValueError(sample)
        record["samples"].append(dict(rep=rep,shape=shape,**sample))
        verify_keys(db, pg, output, keys, [] if op == "delete" else changed)
        if series or at+1 == len(batches):
            final.extend(changed)
        else:
            inverse, back = payload(op,keys,True)
            batch.write_bytes(wire(back))
            if pg:
                postgres(db, inverse, batch)
            else:
                result = native(d, inverse, batch, output)
                output.unlink()
                if result["rows"] != n:
                    raise ValueError(result)
            verify_keys(db, pg, output, keys, [] if op == "insert" else back)
    if pg:
        record["after"] = int(db.sql("SELECT pg_total_relation_size('kv')"))
        db.ctl("-m", "fast", "restart")
        record["scan"] = db.timed(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{output}' (FORMAT binary)")
    else:
        record["after"] = stored_bytes(d)
        record["scan"] = native(d, "scan", src, output)
    verify_all(src, output, op, final)
    output.unlink()
    if pg:
        db.sql("DROP TABLE kv, edits, probes")
    else:
        (d/"tree.nxb").unlink()
        nodes, = d.glob("nodes.*")
        nodes.unlink()
    record["verified"] = n+delta*(SERIES if series else 1)
    print(n, op, run, engine, "verified", record["verified"],
          [s["ns"]/1e6 for s in record["samples"][:8]], flush=True)
    return record


def compare(smoke, split_values, series=False, reuse=False):
    engines = COMPARISON if reuse else ENGINES
    name = "reuse-edits" if reuse else ("split-edits" if split_values else "edits")
    if series:
        name += "-series"
    path = ROOT/"out"/(name + ("-smoke.jsonl" if smoke else ".jsonl"))
    with cluster() as db, path.open("w") as out:
        print(json.dumps({"pg":db.sql("select version()"),"batch":BATCH,"split_values":split_values,"series":series,"reuse":reuse}),file=out,flush=True)
        for n in SIZES[:1] if smoke else SIZES:
            base(db.root/"base", n)
            for run in ((1,) if smoke else (1,2)):
                for op in (OPS if run == 1 else OPS[::-1]):
                    for engine in (engines if run == 1 else engines[::-1]):
                        record = trial(db,n,op,run,engine,split_values,series)
                        print(json.dumps(record),file=out,flush=True)
    print(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke",action="store_true")
    parser.add_argument("--split-values",action="store_true",help="separate payloads from the index")
    parser.add_argument("--series",action="store_true",help="keep 50 successive spread batches per run")
    parser.add_argument("--reuse",action="store_true",help="compare the split, recycling and PostgreSQL stores")
    args = parser.parse_args()
    compare(args.smoke,args.split_values or args.reuse,args.series,args.reuse)
