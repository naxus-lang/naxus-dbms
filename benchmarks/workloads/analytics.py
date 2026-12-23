"""The exact same logical queries, including all projected results, on each DB."""
from datasets.articles import grouped
from workloads.common import aggregate_queries, measure

ROUNDS = 10


def queries(table):
    cases = aggregate_queries(table, 1001)
    cases["group"] = (
        f"SELECT score, COUNT(*), SUM(published), SUM(id) FROM {table} "
        "GROUP BY score ORDER BY score",
        grouped(),
    )
    return cases


def run(report, engines, stack, paired):
    cases = queries(report["table"])
    report["queries"] = {k: sql for k, (sql, _) in cases.items()}
    report["rounds"] = ROUNDS
    for name, engine in engines.items():
        info = report["engines"][name]
        info["verified_rows"] = engine.verify()
        info["plans"] = {k: engine.plan(sql) for k, (sql, _) in cases.items()}
        engine.finish_plans()
        if paired:
            engine.prepare_timer(stack, cases)
    for name, data in measure(engines, lambda i: cases, ROUNDS, paired).items():
        report["engines"][name].update(data)
