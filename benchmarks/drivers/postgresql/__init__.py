import os

import psycopg

from datasets.articles import N, check
from drivers.base import Relational


class PostgreSQL(Relational):
    name = "pg"
    connection_error = psycopg.OperationalError
    lock_error = psycopg.Error
    session_sql = ("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
                   "SET statement_timeout = '60s'", "SET lock_timeout = '3s'")
    settings_sql = """SELECT name, setting FROM pg_settings WHERE name IN
        ('server_version','transaction_isolation','fsync','synchronous_commit',
         'full_page_writes','block_size','shared_buffers','max_parallel_workers_per_gather')"""
    source = f"SELECT generate_series(1,{N}) AS n"
    method = "EXPLAIN ANALYZE TIMING OFF, Execution Time (ms)"

    def connect(self, admin=False):
        return psycopg.connect(host="pg", user="postgres", dbname="lab",
                               password=os.environ["LAB_PG"], connect_timeout=5,
                               prepare_threshold=None)

    def check_conflict(self, exc):
        check(exc.sqlstate, "55P03")
        return exc.sqlstate

    def analyze(self):
        self.cur.execute(f"ANALYZE {self.table}")

    def internal(self, sql, expected):
        self.cur.execute("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + sql)
        plan = self.cur.fetchone()[0][0]
        check(plan["Plan"]["Actual Rows"], len(expected))
        check(plan["Plan"]["Actual Loops"], 1)
        return round(plan["Execution Time"] * 1e6)
