"""The exact same logical queries, including all projected results, on each DB."""
from datasets.articles import N, grouped
from workloads import scale
from workloads.common import aggregate_queries, measure

ROUNDS = 10


def queries(table, rows=N):
    cases = aggregate_queries(table, 1001, rows)
    cases["group"] = (
        f"SELECT score, COUNT(*), SUM(published), SUM(id) FROM {table} "
        "GROUP BY score ORDER BY score",
        grouped(rows),
    )
    return cases


def run(report, engines, stack, paired):
    scaled = report["mode"] == "scale"
    cases = queries(report["table"], report["rows"])
    report["queries"] = {k: sql for k, (sql, _) in cases.items()}
    report["rounds"] = ROUNDS
    for name, engine in engines.items():
        info = report["engines"][name]
        if scaled:
            scale.configure(engine)
            info["verification"] = scale.verify(engine, report["rows"])
            info["verified_rows"] = report["rows"]
        else:
            info["verified_rows"] = engine.verify()
        info["plans"] = {k: engine.plan(sql) for k, (sql, _) in cases.items()}
        engine.finish_plans()
        if paired:
            engine.prepare_timer(stack, cases)
    def show_round(i):
        scale.progress(report["table"], "warmup" if i < 0 else "round", i + 1 if i >= 0 else -i)

    results = measure(engines, lambda i: cases, ROUNDS, paired, show_round if scaled else None)
    for name, data in results.items():
        report["engines"][name].update(data)
