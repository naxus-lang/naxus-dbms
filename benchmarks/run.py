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
    parser.add_argument("mode", choices=("run", "verify", "analytics", "internal", "scale"))
    parser.add_argument("table", type=articles.table_name)
    parser.add_argument("--rows", type=int, choices=articles.SIZES)
    args = parser.parse_args()
    if (args.mode == "scale") != (args.rows is not None):
        parser.error("--rows is required for scale and unavailable for other modes")
    analytical = args.mode in ("analytics", "internal", "scale")
    report = {
        "schema": 1, "mode": args.mode, "dataset": articles.NAME,
        "rows": args.rows or articles.N, "table": args.table, "warmup": WARMUP,
        "platform": platform.machine(), "python": platform.python_version(),
        "drivers": {key: version(key) for key in (
            "psycopg", "mysql-connector-python", "oracledb", "clickhouse-connect", "duckdb")},
        "engines": {},
    }
    with ExitStack() as stack:
        engines = {}
        for driver in registered(analytical):
            options = {"rows": args.rows} if args.rows and driver.name in ("duckdb", "clickhouse") else {}
            engine = driver(stack, args.table, args.mode == "run", **options)
            engines[driver.name] = engine
            report["engines"][driver.name] = {"settings": engine.settings}
            print(driver.name, "connected", file=sys.stderr)
        if analytical:
            analytics.run(report, engines, stack, args.mode in ("internal", "scale"))
        else:
            transactions.run(report, engines, args.mode == "verify")
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
