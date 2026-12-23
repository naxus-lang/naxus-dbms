"""Two-session correctness checks, single-client timings and restart checks."""
from datasets.articles import N, REVISION, TOTAL, check
from workloads.common import (WARMUP, aggregate_queries, client_time, measure,
                              medians, rotate, transaction_queries)

ROUNDS = 9


def verify_state(engine, revision):
    table = engine.table
    check(engine.read(f"""SELECT COUNT(*), MIN(id), MAX(id), SUM(published), SUM(score),
          SUM(LENGTH(body)), SUM(revision) FROM {table}"""),
          [(N, 1, N, N // 1000, TOTAL, 512 * N, revision)])
    check(engine.read(f"SELECT revision FROM {table} WHERE id=42"), [(revision,)])


def conflict(engine):
    table = engine.table
    query = f"SELECT revision FROM {table} WHERE id=42"
    update = f"UPDATE {table} SET revision=revision+1 WHERE id=42 AND revision=0"
    with engine.session() as (other, b):
        def revision():
            b.execute(query)
            return b.fetchall()

        engine.cur.execute(update)
        check(engine.cur.rowcount, 1)
        check(revision(), [(0,)])
        try:
            b.execute(query + " FOR UPDATE NOWAIT")
            b.fetchall()
        except engine.lock_error as exc:
            code = engine.check_conflict(exc)
            other.rollback()
        else:
            raise ValueError("Missing lock conflict")
        engine.con.rollback()
        check(revision(), [(0,)])
        check(engine.commit_update(update), 1)
        check(revision(), [(1,)])
        b.execute(update)
        check(b.rowcount, 0)
        b.execute(f"DELETE FROM {table} WHERE id=42")
        check(b.rowcount, 1)
        check(revision(), [])
        other.rollback()
        check(revision(), [(1,)])
    return code


def access_paths(engine):
    """Optional within-engine control: only the index hint changes."""
    result = {}
    cases = aggregate_queries(engine.table, 1)
    for label in ("rare", "common"):
        sql, expected = cases[label]
        variants = engine.variants(sql)
        plans = {k: engine.actual_plan(stmt) for k, stmt in variants.items()}
        samples = {name: [] for name in variants}
        for i in range(-WARMUP, ROUNDS):
            for name in rotate(variants, i):
                ns = client_time(engine, variants[name], expected)
                if i >= 0:
                    samples[name].append(ns)
        result[label] = {"actual": plans, "samples_ns": samples, "median_ms": medians(samples)}
    engine.con.rollback()
    return result


def run(report, engines, verify_only):
    table = report["table"]
    check(REVISION, 1 + WARMUP + ROUNDS)
    report["rounds"] = 0 if verify_only else ROUNDS
    if verify_only:
        report["warmup"] = 0
        for name, engine in engines.items():
            verify_state(engine, REVISION)
            report["engines"][name]["verified_rows"] = engine.verify()
        return

    def cases_at(i):
        return transaction_queries(table, 1 + (i * 7919) % (N - 1000))

    for name, engine in engines.items():
        info = report["engines"][name]
        engine.setup()
        verify_state(engine, 0)
        info["nowait"] = conflict(engine)
        verify_state(engine, 1)
        info["plans"] = {k: engine.plan(q) for k, (q, _) in transaction_queries(table, 1001).items()
                         if k != "commit"}
        engine.finish_plans()
    results = measure(engines, cases_at, ROUNDS)
    for name, engine in engines.items():
        verify_state(engine, REVISION)
        report["engines"][name].update(results[name])
        if hasattr(engine, "variants"):
            report[name + "_control"] = access_paths(engine)
