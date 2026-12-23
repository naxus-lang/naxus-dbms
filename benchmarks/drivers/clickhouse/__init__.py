from contextlib import closing
import os
import time
from urllib.request import urlopen

import clickhouse_connect

from datasets.articles import N, REVISION, check
from drivers.base import Engine


def wait_for_http():
    # Container startup can precede availability of the HTTP listener.
    deadline = time.monotonic() + 120
    while True:
        try:
            with urlopen("http://clickhouse:8123/ping", timeout=3) as response:
                if response.read().strip() == b"Ok.":
                    return
                raise OSError("Unexpected ClickHouse readiness response")
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


class ClickHouse(Engine):
    name = "clickhouse"
    method = "buffered HTTP response, X-ClickHouse-Summary.elapsed_ns"

    def __init__(self, stack, table, initialize, rows=N):
        self.table = table
        wait_for_http()
        self.ch = ch = stack.enter_context(closing(clickhouse_connect.get_client(
            host="clickhouse", username="lab", password=os.environ["LAB_CH"],
            database="lab", settings={"max_threads": 2, "use_query_cache": 0},
            connect_timeout=5, send_receive_timeout=60, query_retries=0)))

        if int(ch.command(f"EXISTS TABLE {table}")) == 0:
            ch.command(f"""CREATE TABLE {table} (
                id Int32, published Int32, score Int32, revision Int32, body String
                ) ENGINE=MergeTree ORDER BY id""")
        existing = int(ch.command(f"SELECT count() FROM {table}"))
        if existing == 0:
            ch.command(f"""INSERT INTO {table}
                SELECT n, n % 1000 = 0, n % 97, if(n = 42, {REVISION}, 0),
                       concat('a', repeat('b', 511))
                FROM (SELECT number+1 AS n FROM numbers({rows}))""")
        cfg = dict(self.read("SELECT name, value FROM system.settings "
                        "WHERE name IN ('max_threads', 'use_query_cache')"))
        cfg["reused_table"] = existing > 0
        cfg["version"] = ch.server_version
        cfg["engine"] = "MergeTree ORDER BY id"
        self.settings = cfg

    def read(self, sql):
        return self.ch.query(sql).result_rows

    def internal(self, sql, expected):
        # Buffer the entire response before the server finalizes its HTTP headers.
        result = self.ch.query(sql, settings={"wait_end_of_query": 1})
        check(result.result_rows, expected)
        check(int(result.summary["result_rows"]), len(expected))
        return int(result.summary["elapsed_ns"])
