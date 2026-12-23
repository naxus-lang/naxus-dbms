"""Replay the same ordered requests on two PG layouts and a columnar table."""
from contextlib import ExitStack, closing
import json
from pathlib import Path
from random import Random
import secrets
import tempfile
from time import perf_counter_ns

from datasets.articles import check
from datasets.messages import body
from workloads.common import mark_round, rotate
from workloads.scale import progress

N = 100_000
BLOCK = 400
ROUNDS = 6
CASES = [(ratio, shape) for ratio in (95, 80, 50, 10)
         for shape in ("numbers", "detail", "mixed")] + [(100, "analytics")]
ENGINES = ("row", "split", "column")


def trace(ratio, shape, index):
    if shape == "analytics":
        return [("group", 0)] * 6
    rng = Random(29000 + 100 * index + ratio)
    reads = BLOCK * ratio // 100
    actions = [(("detail" if shape == "detail" else "numbers") if j < reads else "write",
                rng.randint(1, N)) for j in range(BLOCK)]
    if shape == "mixed":
        for i in range(reads):
            if i < 2:
                actions[i] = "group", 0
            elif i % 5 == 0:
                actions[i] = "detail", actions[i][1]
    rng.shuffle(actions)
    return actions


def statements(main, extra):
    return {
        "numbers": f"SELECT id,score,revision FROM {main} WHERE id=",
        "detail": f"SELECT id,score,revision,body FROM {main}" +
                  (f" JOIN {extra} USING(id)" if extra else "") + " WHERE id=",
        "group": f"SELECT score, COUNT(*), SUM(id), SUM(revision) FROM {main} GROUP BY score ORDER BY score",
        "write": f"UPDATE {main} SET revision=revision+1 WHERE id=",
    }


def prepare(stack, pg, duck, path, names):
    row, split, extra, column = names
    schema = "(id INTEGER PRIMARY KEY,score INTEGER NOT NULL,revision INTEGER NOT NULL,body VARCHAR(512) NOT NULL)"
    pg.execute(f"CREATE TABLE {row} {schema}")
    stack.callback(pg.execute, f"DROP TABLE {row}")
    with pg.cursor() as cur, cur.copy(f"COPY {row} FROM STDIN WITH (FORMAT CSV)") as copier, path.open("rb") as f:
        while data := f.read(1 << 20):
            copier.write(data)
    for table, cols, subset in [(split, "score INTEGER NOT NULL,revision INTEGER NOT NULL", "score,revision"),
                                (extra, "body VARCHAR(512) NOT NULL", "body")]:
        pg.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY,{cols})")
        stack.callback(pg.execute, f"DROP TABLE {table}")
        pg.execute(f"INSERT INTO {table} SELECT id,{subset} FROM {row} ORDER BY id")
    for table in (row, split, extra):
        pg.execute(f"ANALYZE {table}")
    duck.execute(f"CREATE TABLE {column} {schema}")
    duck.execute(f"COPY {column} FROM '{path}' (FORMAT CSV, HEADER FALSE)")
    duck.execute("CHECKPOINT")
    return {"row": (pg, statements(row, None)), "split": (pg, statements(split, extra)),
            "column": (duck, statements(column, None))}


def verify(db, sql, bodies, rev):
    base = sql["detail"].split(" WHERE")[0]
    count = 0
    for start in range(1, N+1, 10000):
        rows = db.execute(f"{base} WHERE id BETWEEN {start} AND {start+9999} ORDER BY id").fetchall()
        check(len(rows), 10000)
        for i, row in enumerate(rows, start):
            check(row, (i, i % 97, rev[i], bodies[i]))
        count += len(rows)
    return count


def execute(db, sql, ops):
    elapsed, values = [], []
    start = perf_counter_ns()
    for kind, key in ops:
        begin = perf_counter_ns()
        result = db.execute(sql[kind] + key)
        if kind == "write":
            value = result.rowcount if result.rowcount >= 0 else result.fetchone()[0]
        elif kind == "group":
            value = result.fetchall()
        else:
            value = result.fetchone()
        end = perf_counter_ns()
        values.append(value)
        elapsed.append(end - begin)
    return dict(elapsed_ns=perf_counter_ns()-start, latency_ns=elapsed), values


def run():
    import duckdb
    from drivers.postgresql import PostgreSQL

    names = ["nxm_" + secrets.token_hex(6) for _ in range(4)]
    bodies = [""] + [body(i, True) for i in range(1, N+1)]
    rev = [0] * (N+1)
    groups = [[k, 0, 0, 0] for k in range(97)]
    for i in range(1, N+1):
        groups[i % 97][1] += 1
        groups[i % 97][2] += i
    out = dict(mode="mixed", rows=N, warmup=1, rounds=ROUNDS, engines={})
    with tempfile.TemporaryDirectory(dir="/data") as tmp, ExitStack() as stack:
        path = Path(tmp)/"data.csv"
        with path.open("w", encoding="ascii") as f:
            for i in range(1, N+1):
                f.write(f"{i},{i%97},0,{bodies[i]}\n")
        driver = PostgreSQL(stack, names[0], False)
        pg = driver.con
        pg.autocommit = True
        duck = stack.enter_context(closing(duckdb.connect(str(Path(tmp)/"column.duckdb"),
                                                        config={"threads": 2, "memory_limit": "2GB"})))
        engines = prepare(stack, pg, duck, path, names)
        for name, (db, sql) in engines.items():
            plans = {k: db.execute("EXPLAIN " + q + ("" if k == "group" else "42")).fetchall()
                     for k, q in sql.items()}
            out["engines"][name] = dict(samples={}, sql=sql, plans=plans,
                settings=driver.settings if name != "column" else dict(version=duckdb.__version__, threads=2),
                before=verify(db, sql, bodies, rev))
            progress(name, "prepared")
        for i in range(-1, ROUNDS):
            mark_round(i)
            for ratio, shape in rotate(CASES, i):
                label = f"{ratio}_{shape}"
                want, ops = [], []
                for kind, key in trace(ratio, shape, i):
                    ops.append((kind, str(key) if key else ""))
                    if kind == "write":
                        rev[key] += 1
                        groups[key % 97][3] += 1
                        want.append(1)
                    elif kind == "group":
                        want.append(list(map(tuple, groups)))
                    else:
                        vals = (key, key % 97, rev[key])
                        want.append(vals if kind == "numbers" else (*vals, bodies[key]))
                for name in rotate(ENGINES, i):
                    sample, got = execute(*engines[name], ops)
                    for actual, expected in zip(got, want, strict=True):
                        check(actual, expected)
                    if i >= 0:
                        out["engines"][name]["samples"].setdefault(label, []).append(sample)
        mark_round(ROUNDS)
        for name, (db, sql) in engines.items():
            out["engines"][name]["after"] = verify(db, sql, bodies, rev)
        out["commits_per_layout"] = sum(rev)
    return out


if __name__ == "__main__":
    print(json.dumps(run()))
