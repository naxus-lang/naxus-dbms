"""Verify the M29.8 matrix and report microseconds from raw trial CSV."""
import csv
import sys
from collections import defaultdict
from functools import lru_cache
from statistics import median


@lru_cache(None)
def oracle(n, graph, rows):
    # Build legal prefixes in ID order. Rank only complete orders.
    best = (float("inf"), 0)

    def visit(order, remaining, size, cost):
        nonlocal best
        if not remaining:
            pool = list(range(n))
            rank, scale = 0, 1
            for i in order:
                p = pool.index(i)
                rank += scale * p
                scale *= len(pool)
                pool[p] = pool[-1]
                pool.pop()
            best = min(best, (cost, rank))
            return
        for i in remaining:
            if graph != 1 and i and i-1 not in order and i+1 not in order:
                if graph != 2 or i != n-1:
                    continue
            candidate = cost + size * (1 + (3*i+n) % 5)
            # Enumerate every legal small order. Larger cases have
            # nonnegative residual cost, so tied optima are retained.
            if n <= 6 or candidate <= best[0]:
                visit(order+[i], remaining-{i}, size // (1 << [1, 0, 2][i % 3]), candidate)

    visit([], set(range(n)), rows, 0)
    return best


def matrix():
    cases = {("join", n, g, 65536) for n in (3, 6, 9, 10) for g in range(3)}
    for rows in (31, 65536, 1048576, 8388608):
        cases.add(("join", 6, 1, rows))
        cases.update((op, 0, 0, rows) for op in ("point", "filter", "sum"))
    cases.update({("emptySum", 0, 0, 257), ("emptyFilter", 0, 0, 257), ("emptyJoin", 3, 1, 257)})
    return {(op, n, g, rows, mode) for op, n, g, rows in cases
            for mode in (("CC", "CG", "GC", "GG", "EC") if n else ("CC", "CG"))}


def report(path, metal):
    groups = defaultdict(list)
    with open(path) as stream:
        for r in csv.DictReader(stream):
            op, mode = r["op"], r["requested"]
            n, g, rows = (int(r[k]) for k in ("n", "graph", "rows"))
            key = op, n, g, rows, mode
            if r["actual"] != (mode if metal else mode.replace("G", "C")):
                raise ValueError(("backend", key))
            if (int(r["cost"]), int(r["rank"])) != oracle(n, g, rows):
                raise ValueError(("minimum", key))
            if bool(int(r["metal"])) != (r["actual"][1] == "G"):
                raise ValueError(("buffers", key))
            if op.startswith("empty") and (int(r["sum"]) or int(r["hits"])):
                raise ValueError(("empty", key))
            if op == "join" and rows >= 65536 and int(r["hits"]) != rows >> n:
                raise ValueError(("cardinality", key))
            groups[key].append(r)
    if groups.keys() != matrix():
        raise ValueError(groups.keys() ^ matrix())
    print("op n graph rows mode plan exec total min max copy wait gpu fetch host metal rss hits")
    for key, group in sorted(groups.items()):
        if sorted(int(r["trial"]) for r in group) != list(range(-1, 7)):
            raise ValueError(("trials", key))

        def stat(k, f=median):
            return f(float(r[k]) for r in group if int(r["trial"]) >= 0)

        print(*key, stat("plan"), stat("exec"), stat("total"), stat("total", min),
              stat("total", max), *(stat(k) for k in ("copy", "submit_wait", "gpu", "fetch")),
              *(int(stat(k)) for k in ("host", "metal", "rss", "hits")))


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("metal", "cpu"):
        sys.exit("usage: check_query.py metal|cpu trials.csv")
    report(sys.argv[2], sys.argv[1] == "metal")
