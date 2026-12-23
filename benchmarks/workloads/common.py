"""Timing and validation shared by transactional and analytical workloads."""
from statistics import median
import sys
import time

from datasets.articles import BODY, N, check, totals

WARMUP = 2


def mark_round(i):
    """Emit the boundary before round i (and once after the last round)."""
    print("iteration", i, time.time_ns(), file=sys.stderr, flush=True)


def aggregate_queries(table, start, rows=N):
    total, published = totals(rows)
    prefix = f"SELECT COUNT(*), SUM(score) FROM {table} WHERE "
    return {
        "range": (prefix + f"id BETWEEN {start} AND {start + 999}",
                  [(1000, sum(i % 97 for i in range(start, start + 1000)))]),
        "rare": (prefix + "published=1", [(rows // 1000, published)]),
        "common": (prefix + "published=0", [(rows - rows // 1000, total - published)]),
    }


def transaction_queries(table, key):
    return {
        "point": (f"SELECT score, body FROM {table} WHERE id={key}", [(key % 97, BODY)]),
        **aggregate_queries(table, key),
        "commit": (f"UPDATE {table} SET revision=revision+1 WHERE id=42", None),
    }


def rotate(items, i):
    order = list(items)
    offset = i % len(order)
    return order[offset:] + order[:offset]


def medians(samples):
    return {name: median(times) / 1e6 for name, times in samples.items()}


def client_time(engine, sql, expected):
    begin = time.perf_counter_ns()
    if expected is None:
        got = engine.commit_update(sql)
        expected = 1
    else:
        got = engine.read(sql)
    elapsed = time.perf_counter_ns() - begin
    check(got, expected)
    return elapsed


def measure(engines, cases_at, rounds, paired=False, on_round=None):
    """Rotate products, alternate internal/client order, discard warmups."""
    keys = cases_at(0).keys()
    modes = ("samples_ns", "internal_ns") if paired else ("samples_ns",)
    results = {name: {mode: {key: [] for key in keys} for mode in modes} for name in engines}
    for i in range(-WARMUP, rounds):
        if on_round:
            on_round(i)
        order = rotate(engines, i)
        mode_order = modes[::-1] if i % 2 else modes
        for key, (sql, expected) in cases_at(i).items():
            for name in order:
                engine = engines[name]
                for mode in mode_order:
                    if mode == "samples_ns":
                        ns = client_time(engine, sql, expected)
                    else:
                        ns = engine.internal(sql, expected)
                    if ns <= 0:
                        raise ValueError((name, key, mode, ns))
                    if i >= 0:
                        results[name][mode][key].append(ns)
    for name, info in results.items():
        info["median_ms"] = medians(info["samples_ns"])
        if paired:
            info["internal_method"] = engines[name].method
            info["internal_median_ms"] = medians(info["internal_ns"])
    return results
