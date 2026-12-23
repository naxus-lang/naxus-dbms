"""Docker client entry point. Only completed runs write JSON to stdout."""
import argparse
from contextlib import ExitStack
from importlib.metadata import version
import json
import platform
import sys

from datasets import articles
from drivers import registered
from workloads import analytics, transactions
from workloads.common import WARMUP


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("run", "verify", "analytics", "internal"))
    parser.add_argument("table", type=articles.table_name)
    args = parser.parse_args()
    analytical = args.mode in ("analytics", "internal")
    report = {
        "schema": 1, "mode": args.mode, "dataset": articles.NAME,
        "rows": articles.N, "table": args.table, "warmup": WARMUP,
        "platform": platform.machine(), "python": platform.python_version(),
        "drivers": {key: version(key) for key in (
            "psycopg", "mysql-connector-python", "oracledb", "clickhouse-connect", "duckdb")},
        "engines": {},
    }
    with ExitStack() as stack:
        engines = {}
        for driver in registered(analytical):
            engine = driver(stack, args.table, args.mode == "run")
            engines[driver.name] = engine
            report["engines"][driver.name] = {"settings": engine.settings}
            print(driver.name, "connected", file=sys.stderr)
        if analytical:
            analytics.run(report, engines, stack, args.mode == "internal")
        else:
            transactions.run(report, engines, args.mode == "verify")
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
