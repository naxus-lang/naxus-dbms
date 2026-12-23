"""Measure projection and substring scans on two byte-for-byte verified workloads."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import secrets
import tempfile
import zlib

from datasets.articles import check, table_name
from datasets.messages import MARKER, SIZE, record
from workloads import analytics, scale
from workloads.common import WARMUP, mark_round, measure

ROUNDS = 20
KINDS = ("fixed", "varied")
SIZES = (100_000, 1_000_000)


def generate(path, rows, varied):
    # Grammar and suffixes contain no CSV delimiters, quoting or line breaks.
    sample = bytearray()
    with path.open("w", encoding="ascii") as stream:
        for i in range(1, rows + 1):
            row = record(i, varied)
            check(len(row[-1]), SIZE)
            if i <= 10_000:
                sample.extend(row[-1].encode("ascii"))
            stream.write(",".join(map(str, row)) + "\n")
    return {"sample_bytes": len(sample), "deflate_bytes": len(zlib.compress(sample, 6))}


def batches(path, size):
    with path.open(encoding="ascii") as stream:
        block = []
        for line in stream:
            *fields, text = line.rstrip("\n").split(",")
            block.append((*map(int, fields), text))
            if len(block) == size:
                yield block
                block = []
        if block:
            yield block


def load(db, name, path, kind, rows, stack):
    if db.name == "clickhouse":
        db.ch.command(f"""CREATE TABLE {name} (id Int32, published Int32, score Int32,
                     revision Int32, body String) ENGINE=MergeTree ORDER BY id""")
        stack.callback(db.ch.command, f"DROP TABLE {name} SYNC")
        for block in batches(path, 50000):
            db.ch.insert(name, block, column_names=["id", "published", "score", "revision", "body"])
        db.ch.command(f"OPTIMIZE TABLE {name} FINAL")
    elif db.name == "duckdb":
        db.db.execute(f"""CREATE TABLE {name} (id INTEGER, published INTEGER,
                       score INTEGER, revision INTEGER, body VARCHAR)""")
        stack.callback(db.db.execute, f"DROP TABLE {name}")
        db.db.execute(f"COPY {name} FROM '{path}' (FORMAT CSV, HEADER FALSE)")
        db.db.execute("CHECKPOINT")
    else:
        space = ""
        key = "PRIMARY KEY"
        if db.name == "oracle":
            # A pair of million-row tables exceeds the 1 GiB NXLAB quota.
            space = " TABLESPACE " + ("nxlab" if rows == 100_000 or kind == "fixed" else "nxscale")
            key += " USING INDEX" + space
        db.cur.execute(f"""CREATE TABLE {name} (id INTEGER {key}, published INTEGER NOT NULL,
                   score INTEGER NOT NULL, revision INTEGER NOT NULL,
                   body {db.body_type}(512) NOT NULL){db.suffix}{space}""")
        db.con.commit()

        def cleanup():
            db.con.rollback()
            db.cur.execute(f"DROP TABLE {name}" + (" PURGE" if db.name == "oracle" else ""))
            db.con.commit()

        stack.callback(cleanup)
        if db.name == "pg":
            with db.cur.copy(f"COPY {name} FROM STDIN WITH (FORMAT CSV)") as copy, path.open("rb") as src:
                while chunk := src.read(1 << 20):
                    copy.write(chunk)
        else:
            params = ":1,:2,:3,:4,:5" if db.name == "oracle" else "%s,%s,%s,%s,%s"
            for block in batches(path, 2000):
                db.cur.executemany(f"INSERT INTO {name} (id,published,score,revision,body) VALUES ({params})", block)
                db.con.commit()
        db.con.commit()
        db.cur.execute(f"CREATE INDEX idx_{name} ON {name}(published){space}")
        db.con.commit()
        if db.name == "oracle":
            db.cur.execute(f"""BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{name.upper()}',
                method_opt=>'FOR ALL COLUMNS SIZE 1 FOR COLUMNS SIZE 2 published'); END;""")
        elif db.name == "pg":
            db.cur.execute(f"ANALYZE {name}")
        else:
            db.read(f"ANALYZE TABLE {name}")
        db.con.commit()


def verify(db, table, path, n):
    check(db.read(f"SELECT COUNT(*) FROM {table}"), [(n,)])
    total = 0
    if db.name == "oracle":
        db.cur.arraysize = 1024
    for expected in batches(path, 10000):
        first, last = expected[0][0], expected[-1][0]
        got = db.read(f"""SELECT id,published,score,revision,body FROM {table}
                          WHERE id BETWEEN {first} AND {last} ORDER BY id""")
        check(len(got), len(expected))
        for row, want in zip(got, expected):
            check(tuple(row), want)
        total += len(got)
    check(total, n)
    return total


def queries(names, rows):
    hits = range(3, rows + 1, 20)
    search = [(len(hits), sum(i % 97 for i in hits), sum(hits))]
    result = {}
    for kind, name in names.items():
        result["group_" + kind] = analytics.queries(name, rows)["group"]
        result["search_" + kind] = (
            f"SELECT COUNT(*), SUM(score), SUM(id) FROM {name} WHERE body LIKE '%{MARKER}%'",
            search,
        )
    return result


def run(table, rows):
    from drivers import registered
    names = {kind: "nxt_" + secrets.token_hex(6) for kind in KINDS}
    cases = queries(names, rows)
    out = dict(mode="text", rows=rows, rounds=ROUNDS, warmup=WARMUP, names=names,
               queries={k: q for k, (q, _) in cases.items()}, engines={}, compression={},
               expected=cases["search_fixed"][1])
    with tempfile.TemporaryDirectory(dir="/data") as tmp, ExitStack() as stack:
        paths = {kind: Path(tmp) / (kind + ".csv") for kind in KINDS}
        for kind, path in paths.items():
            out["compression"][kind] = generate(path, rows, kind == "varied")
        engines = {}
        for driver in registered(True):
            opts = dict(rows=rows) if driver.name in ("clickhouse", "duckdb") else {}
            db = driver(stack, table, False, **opts)
            scale.configure(db)
            engines[db.name] = db
            info = dict(settings=db.settings, verified={}, storage={})
            out["engines"][db.name] = info
            for kind, name in names.items():
                scale.progress(db.name, kind, "load")
                load(db, name, paths[kind], kind, rows, stack)
                info["verified"][kind] = verify(db, name, paths[kind], rows)
                if db.name == "clickhouse":
                    info["storage"][kind] = db.read(f"""SELECT data_compressed_bytes,data_uncompressed_bytes
                        FROM system.columns WHERE database='lab' AND table='{name}' AND name='body'""")
                elif db.name == "duckdb":
                    info["storage"][kind] = db.read(f"""SELECT compression,sum(count) FROM pragma_storage_info('{name}')
                        WHERE column_name='body' AND segment_type='VARCHAR' GROUP BY compression""")
            info["plans"] = {k: db.plan(sql) for k, (sql, _) in cases.items()}
            db.finish_plans()
            db.prepare_timer(stack, cases)

        def order(i):
            kinds = KINDS if i % 4 in (0, 3) else KINDS[::-1]
            keys = [op + "_" + kind for op in ("group", "search") for kind in kinds]
            return {k: cases[k] for k in keys}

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
