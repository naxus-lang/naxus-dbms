"""Compare joining detail rows with aggregating by key before the same join."""
from contextlib import ExitStack
import argparse
import json
import secrets

from datasets.articles import SIZES, check, grouped, table_name
from workloads import scale
from workloads.common import WARMUP, mark_round, measure

ROUNDS = 10
LOOKUP = [(i, i % 7, 1 + (17 * i) % 13) for i in range(97)]


def queries(table, dim, rows):
    results = [[i, 0, 0, 0] for i in range(7)]
    for score, count, _, id_sum in grouped(rows):
        _, band, factor = LOOKUP[score]
        row = results[band]
        row[1] += count
        row[2] += count * factor
        row[3] += id_sum
    expected = [tuple(row) for row in results if row[1]]
    direct = f"""SELECT d.band, COUNT(*), SUM(d.factor), SUM(a.id)
        FROM {table} a INNER JOIN {dim} d ON a.score=d.code
        GROUP BY d.band ORDER BY d.band"""
    reduced = f"""SELECT d.band, SUM(g.qty), SUM(g.qty*d.factor), SUM(g.id_total)
        FROM (SELECT score, COUNT(*) AS qty, SUM(id) AS id_total
              FROM {table} GROUP BY score) g INNER JOIN {dim} d ON g.score=d.code
        GROUP BY d.band ORDER BY d.band"""
    return {"direct": (direct, expected), "reduced": (reduced, expected)}


def create_lookup(db, dim, stack):
    if db.name == "clickhouse":
        db.ch.command(f"CREATE TABLE {dim} (code Int32,band Int32,factor Int32) ENGINE=MergeTree ORDER BY code")
        stack.callback(db.ch.command, f"DROP TABLE {dim} SYNC")
        db.ch.insert(dim, LOOKUP, column_names=["code", "band", "factor"])
    else:
        embedded = db.name == "duckdb"
        cursor = db.db if embedded else db.cur
        cursor.execute(f"CREATE TABLE {dim} (code INTEGER PRIMARY KEY,band INTEGER NOT NULL,factor INTEGER NOT NULL)")

        def cleanup():
            if not embedded:
                db.con.rollback()
            cursor.execute(f"DROP TABLE {dim}" + (" PURGE" if db.name == "oracle" else ""))
            if not embedded:
                db.con.commit()

        if not embedded:
            db.con.commit()
        stack.callback(cleanup)
        for code, band, factor in LOOKUP:
            cursor.execute(f"INSERT INTO {dim} VALUES ({code},{band},{factor})")
        if not embedded:
            db.con.commit()
        if db.name == "pg":
            cursor.execute(f"ANALYZE {dim}")
        elif db.name == "mysql":
            db.read(f"ANALYZE TABLE {dim}")
        elif db.name == "oracle":
            cursor.execute(f"BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{dim.upper()}'); END;")
        if not embedded:
            db.con.commit()
    check(db.read(f"SELECT code,band,factor FROM {dim} ORDER BY code"), LOOKUP)


def run(table, rows):
    from drivers import registered
    dim = "nxj_" + secrets.token_hex(6)
    cases = queries(table, dim, rows)
    out = dict(mode="join", table=table, rows=rows, dim=dim, warmup=WARMUP, rounds=ROUNDS,
               queries={key: sql for key, (sql, _) in cases.items()},
               expected=cases["direct"][1], engines={})
    engines = {}
    with ExitStack() as stack:
        for driver in registered(True):
            opts = dict(rows=rows) if driver.name in ("clickhouse", "duckdb") else {}
            db = driver(stack, table, False, **opts)
            engines[db.name] = db
            scale.configure(db)
            verification = scale.verify(db, rows)
            db.finish_plans()
            create_lookup(db, dim, stack)
            plans = {k: db.plan(sql) for k, (sql, _) in cases.items()}
            db.finish_plans()
            db.prepare_timer(stack, cases)
            out["engines"][db.name] = dict(settings=db.settings, verification=verification, plans=plans)

        # Rotate the two equivalent queries independently of the order of the clocks.
        def order(i):
            return cases if i % 4 in (0, 3) else dict(reversed(list(cases.items())))

        result = measure(engines, order, ROUNDS, paired=True, on_round=mark_round)
        mark_round(ROUNDS)
        for key, values in result.items():
            out["engines"][key].update(values)
    return out


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("table", type=table_name)
    parser.add_argument("rows", type=int, choices=SIZES)
    args = parser.parse_args()
    print(json.dumps(run(args.table, args.rows), indent=2))
