"""Replay the selected plans and solve the same recurrence independently."""
import csv
from functools import lru_cache
from math import factorial
from statistics import median
import sys

WEIGHTS = (17,23,11,19,13,22,15,9,10,14)
SHIFTS = (1,2,0,2,1,1,2,1,0,1)
DISCOUNTS = (1,2,0,4,5,3,7,8,9,6)
METHODS = ('cpu','parallel','metal','subsets')


def step(table, joined, rows):
    discount = 3 if DISCOUNTS[table] in joined else 0
    return (WEIGHTS[table]-discount)*rows, rows//(2**SHIFTS[table])


def replay(n, rank):
    assert 0 <= rank < factorial(n)
    tables = list(range(n))
    cost, rows, order = 0, 2**20, []
    while tables:
        rank, pos = divmod(rank, len(tables))
        table = tables[pos]
        tables[pos] = tables[-1]
        tables.pop()
        part, rows = step(table, order, rows)
        cost += part
        order.append(table)
    assert sorted(order) == list(range(n))
    return cost


def optimum(n):
    @lru_cache(None)
    def solve(joined, rows):
        if len(joined) == n:
            return 0
        costs = []
        for table in range(n):
            if table not in joined:
                part, remaining = step(table, joined, rows)
                costs.append(part + solve(joined | {table}, remaining))
        return min(costs)
    return solve(frozenset(), 2**20)


def report(paths):
    data = {}
    for run,path in enumerate(paths):
        with open(path) as f:
            for r in csv.DictReader(f):
                key = (int(r['dimensions']),r['method'],run,int(r['sample']))
                assert key not in data
                data[key] = r
    print('dimensions candidates cost cpu_us parallel_us metal_us subsets_us')
    for n in (5,7,8,9,10):
        best = optimum(n)
        times, ranks = [], set()
        for method in METHODS:
            batch = [data.pop((n,method,run,s)) for run in range(len(paths)) for s in range(8)]
            for r in batch:
                assert int(r['candidates']) == factorial(n)
                assert int(r['wall_ns']) > 0
                assert int(r['cost']) == best == replay(n,int(r['rank']))
                if method != 'subsets':
                    ranks.add(int(r['rank']))
            times.append(round(median(int(r['wall_ns']) for r in batch)/1000,3))
        assert len(ranks)==1
        print(n,factorial(n),best,*times)
    assert not data


if __name__ == '__main__':
    if not __debug__ or len(sys.argv) < 2:
        raise SystemExit('provide CSV paths, without -O')
    report(sys.argv[1:])
