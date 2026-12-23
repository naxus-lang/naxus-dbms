"""Load the final articles-v1 snapshot, independently of the transaction lab."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import sys

from datasets.articles import N, REVISION, SIZES, check, table_name


def progress(*args):
    print(*args, file=sys.stderr, flush=True)


def extend_lab(engine):
    # Keep the original 1 GiB tablespace and the existing tables unchanged.
    with engine.session(admin=True) as (_, cur):
        cur.execute("SELECT 1 FROM dba_tablespaces WHERE tablespace_name='NXSCALE'")
        if not cur.fetchall():
            cur.execute("""CREATE TABLESPACE nxscale DATAFILE
                '/opt/oracle/oradata/FREE/FREEPDB1/nxscale01.dbf'
                SIZE 128M AUTOEXTEND ON NEXT 128M MAXSIZE 9G""")
        cur.execute("ALTER USER nxlab QUOTA 9G ON nxscale")


def configure(engine):
    if engine.name == "pg":
        engine.cur.execute("SET statement_timeout = '15min'")
        engine.con.commit()
    elif engine.name == "oracle":
        engine.con.call_timeout = 900000


def verification_sql(name, table):
    # Compare every value inside the DB. Never fetch 5 GB of text into the client.
    distinct = "COUNT(DISTINCT id)"
    body = "body=RPAD('a',512,'b')"
    if name == "mysql":
        body = "CAST(body AS BINARY)=CAST(RPAD('a',512,'b') AS BINARY)"
    elif name == "clickhouse":
        distinct = "uniqExact(id)"
        body = "body=concat('a',repeat('b',511))"
    elif name == "duckdb":
        body = "body='a' || repeat('b',511)"
    return f"""SELECT COUNT(*), MIN(id), MAX(id), {distinct},
        SUM(CASE WHEN published=CASE WHEN MOD(id,1000)=0 THEN 1 ELSE 0 END
            AND score=MOD(id,97)
            AND revision=CASE WHEN id=42 THEN {REVISION} ELSE 0 END
            AND {body} THEN 0 ELSE 1 END)
        FROM {table}"""


def verify(engine, rows):
    sql = verification_sql(engine.name, engine.table)
    result = engine.read(sql)
    check(result, [(rows, 1, rows, rows, 0)])
    progress(engine.name, "verified", rows)
    return {"sql": sql, "counts": list(map(int, result[0]))}


def load(driver, table, rows):
    with ExitStack() as stack:
        db = driver(stack, table, True)
        configure(db)
        name = db.name
        suffix = db.suffix
        primary = "PRIMARY KEY"
        owner = {"pg": "public", "mysql": "lab"}.get(name)
        index_space = ""
        if name == "oracle":
            extend_lab(db)
            suffix = index_space = " TABLESPACE nxscale"
            primary += " USING INDEX TABLESPACE nxscale"
            exists = f"SELECT 1 FROM user_tables WHERE table_name='{table.upper()}'"
            index = f"SELECT 1 FROM user_indexes WHERE table_name='{table.upper()}' AND index_name='IDX_{table.upper()}'"
        else:
            exists = f"SELECT 1 FROM information_schema.tables WHERE table_schema='{owner}' AND table_name='{table}'"
            if name == "pg":
                index = f"SELECT 1 FROM pg_indexes WHERE schemaname='public' AND tablename='{table}' AND indexname='idx_{table}'"
            else:
                index = f"SELECT 1 FROM information_schema.statistics WHERE table_schema='lab' AND table_name='{table}' AND index_name='idx_{table}'"
        if not db.read(exists):
            db.cur.execute(f"""CREATE TABLE {table} (
                id INTEGER {primary}, published INTEGER NOT NULL, score INTEGER NOT NULL,
                revision INTEGER NOT NULL, body {db.body_type}(512) NOT NULL){suffix}""")
            db.con.commit()
        start = int(db.read(f"SELECT COALESCE(MAX(id),0) FROM {table}")[0][0])
        if start < 0 or start > rows or start % N:
            raise ValueError(f"Unexpected prefix in {table}: {start}")
        # Each driver's source generates 1..100000. Bound the undo and redo per commit.
        source = db.source
        if name == "mysql":
            source = f"SELECT n FROM ({source}) digits ORDER BY n LIMIT {N}"
        insert = "INSERT /*+ APPEND */" if name == "oracle" else "INSERT"
        for offset in range(start, rows, N):
            db.cur.execute(f"""{insert} INTO {table} (id,published,score,revision,body)
                SELECT k, CASE WHEN MOD(k,1000)=0 THEN 1 ELSE 0 END, MOD(k,97),
                    CASE WHEN k=42 THEN {REVISION} ELSE 0 END, RPAD('a',512,'b')
                FROM (SELECT n+{offset} AS k FROM ({source}) src) batch""")
            check(db.cur.rowcount, N)
            db.con.commit()
            if offset == start or (offset + N) % 1_000_000 == 0:
                progress(table, name, offset + N, "/", rows)
        if not db.read(index):
            db.cur.execute(f"CREATE INDEX idx_{table} ON {table}(published){index_space}")
            db.con.commit()
        db.analyze()
        db.con.commit()
        progress(table, name, "prepared", rows)


def prepare(table, rows):
    from drivers import registered
    with ThreadPoolExecutor(max_workers=3) as pool:
        tasks = [pool.submit(load, driver, table, rows) for driver in registered(False)]
        for task in tasks:
            task.result()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("table", type=table_name)
    parser.add_argument("rows", type=int, choices=SIZES)
    args = parser.parse_args()
    prepare(args.table, args.rows)
