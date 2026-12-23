from contextlib import closing
import json

import duckdb

from datasets.articles import N, REVISION, check
from drivers.base import Engine


class DuckDB(Engine):
    name = "duckdb"
    method = "EXPLAIN ANALYZE JSON, query.total_time (s)"

    def __init__(self, stack, table, initialize, rows=N):
        self.table = table
        self.db = db = stack.enter_context(closing(duckdb.connect(
            "/data/articles.duckdb", config={"threads": 2, "memory_limit": "2GB"})))

        existing = self.read(f"SELECT count(*) FROM duckdb_tables() WHERE table_name='{table}'")
        db.execute(f"""CREATE TABLE IF NOT EXISTS {table} AS
            SELECT n::INTEGER AS id, (n%1000=0)::INTEGER AS published,
                   (n%97)::INTEGER AS score,
                   CASE WHEN n=42 THEN {REVISION} ELSE 0 END AS revision,
                   'a' || repeat('b',511) AS body
            FROM (SELECT n FROM range(1, {rows+1}) AS ids(n) ORDER BY n) ordered_ids""")
        db.execute("CHECKPOINT")
        cfg = dict(self.read("SELECT name, value FROM duckdb_settings() "
                        "WHERE name IN ('threads', 'memory_limit')"))
        cfg["reused_table"] = existing == [(1,)]
        cfg["version"] = duckdb.__version__
        cfg["engine"] = "embedded, persistent, ordered by id"
        self.settings = cfg

    def read(self, sql):
        return self.db.execute(sql).fetchall()

    def internal(self, sql, expected):
        row = self.db.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql).fetchone()
        plan = json.loads(row[1])
        check(plan["query"]["sql"], "EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
        return round(plan["query"]["total_time"] * 1e9)
