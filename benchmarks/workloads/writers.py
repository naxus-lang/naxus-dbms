"""Independent READ COMMITTED sessions, one committed increment per request."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import json
import secrets
from statistics import median, quantiles
from threading import Barrier
from time import perf_counter_ns

from datasets.articles import check, table_name
from workloads.common import WARMUP, mark_round, rotate

ROUNDS = 7
REQUESTS = 256
CASES = [(1, "same")] + [(n, mode) for n in (2, 4, 8) for mode in ("same", "separate")]


def targets(workers, mode):
    return [1 if mode == "same" else 1 + 1000 * i for i in range(workers)]


@contextmanager
def fixture(db):
    t = "nxw_" + secrets.token_hex(6)
    db.cur.execute(f"""CREATE TABLE {t} (
        id INTEGER PRIMARY KEY, published INTEGER NOT NULL, score INTEGER NOT NULL,
        revision INTEGER NOT NULL, body {db.body_type}(512) NOT NULL){db.suffix}""")
    db.con.commit()
    try:
        db.cur.execute(f"""INSERT INTO {t}(id,published,score,revision,body)
            SELECT id,published,score,0,body FROM {db.table} WHERE id<=8000 ORDER BY id""")
        check(db.cur.rowcount, 8000)
        db.con.commit()
        db.cur.execute(f"CREATE INDEX idx_{t} ON {t}(published)")
        db.con.commit()
        check(db.read(f"SELECT COUNT(*),MIN(id),MAX(id),SUM(revision) FROM {t}"), [(8000, 1, 8000, 0)])
        db.con.commit()
        yield t
    finally:
        db.con.rollback()
        db.cur.execute(f"DROP TABLE {t}" + (" PURGE" if db.name == "oracle" else ""))
        db.con.commit()


def batch(db, table, workers, mode, expected):
    keys = targets(workers, mode)
    share, remainder = divmod(REQUESTS, workers)
    check(remainder, 0)
    starts = []
    barrier = Barrier(workers, timeout=60, action=lambda: starts.append(perf_counter_ns()))

    def write(key):
        times = []
        sql = f"UPDATE {table} SET revision=revision+1 WHERE id={key}"
        try:
            with db.session() as (con, cur):
                barrier.wait()
                for _ in range(share):
                    begin = perf_counter_ns()
                    cur.execute(sql)
                    check(cur.rowcount, 1)
                    con.commit()
                    end = perf_counter_ns()
                    times.append(end - begin)
                return end, times
        except BaseException:
            barrier.abort()
            raise

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(write, keys))
    elapsed = max(end for end, _ in results) - starts[0]
    latencies = [t for _, block in results for t in block]
    check(len(latencies), REQUESTS)
    for key in keys:
        expected[key] = expected.get(key, 0) + share
    check(db.read(f"SELECT id,revision FROM {table} WHERE revision<>0 ORDER BY id"),
          sorted(expected.items()))
    db.con.commit()
    return {"elapsed_ns": elapsed, "latency_ns": latencies}


def summarize(batches):
    check(len(batches), ROUNDS)
    for batch_result in batches:
        check(len(batch_result["latency_ns"]), REQUESTS)
        if min(batch_result["latency_ns"]) <= 0 or batch_result["elapsed_ns"] <= 0:
            raise ValueError("Invalid timer")
    latencies = [v for b in batches for v in b["latency_ns"]]
    return dict(tps=median(REQUESTS * 1e9 / b["elapsed_ns"] for b in batches),
                p50_ms=median(latencies) / 1e6,
                p95_ms=quantiles(latencies, n=100, method="inclusive")[94] / 1e6)


def run(table):
    from drivers import registered
    out = dict(mode="writers", source=table, rows=8000, requests=REQUESTS,
               warmup=WARMUP, rounds=ROUNDS, engines={})
    with ExitStack() as stack:
        states = {}
        for driver in registered(False):
            db = driver(stack, table, False)
            target = stack.enter_context(fixture(db))
            states[db.name] = (db, target, {})
            out["engines"][db.name] = dict(settings=db.settings, samples={}, summary={})
        for i in range(-WARMUP, ROUNDS):
            mark_round(i)
            for workers, mode in rotate(CASES, i):
                label = f"{workers}_{mode}"
                for name in rotate(states, i):
                    db, target, expected = states[name]
                    times = batch(db, target, workers, mode, expected)
                    if i >= 0:
                        out["engines"][name]["samples"].setdefault(label, []).append(times)
        mark_round(ROUNDS)
        for name, (_, _, expected) in states.items():
            info = out["engines"][name]
            info["verified_commits"] = sum(expected.values())
            check(info["verified_commits"], (WARMUP + ROUNDS) * REQUESTS * len(CASES))
            info["summary"] = {key: summarize(blocks) for key, blocks in info["samples"].items()}
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("table", type=table_name)
    args = parser.parse_args()
    print(json.dumps(run(args.table), indent=2))
