"""macOS Native search experiment. Only test data generation is repeated in Python."""
from collections import defaultdict
import csv
import os
from pathlib import Path
import pty
from select import select
import statistics
import subprocess as sp
import sys
import time

ROOT = Path(__file__).resolve().parent
SIZES = (4096, 524288)
TASKS = ('linear', 'binary', 'gather', 'sum', 'filter_sum', 'all')
LAYOUTS = ('row', 'column', 'group128')


def reference(n, timed):
    # Independent of the physical representation. Collapse the last five
    # weighted columns algebraically; exactly every 64th row matches bucket 7.
    def amount(i):
        return (19*i + 11) % 10007 - 5003

    def row(i):
        return (2*i+1 + 2*((37*i+7) % 64) + 3*amount(i)
                + sum((col+1)*((col+3)*i+col) for col in range(3, 8)))

    batches = (4194304//n, 8192, 65536, 2097152//n, 2097152//n, 524288//n)
    if not timed:
        batches = (1,)*6
    query = []
    key = 123
    for _ in range(max(batches[:3])):
        key = (1664525*key+1013904223) % n
        query.append(row(key))
    results = [sum(query[:r]) for r in batches[:3]]
    results += [batches[3]*sum(amount(i) for i in range(n)),
                batches[4]*sum(amount(i) for i in range(0, n, 64)),
                batches[5]*sum(row(i) for i in range(n))]
    return dict(zip(TASKS, zip(batches, results)))


def cases(oracle, timed):
    for n in SIZES:
        for task in TASKS:
            reps, result = oracle[n][task]
            for sample in range(15 if timed else 1):
                for j in range(3):
                    yield n, task, sample, LAYOUTS[(sample+j) % 3], reps, result


def validate(exe, oracle):
    output = sp.check_output([exe], timeout=60, text=True).splitlines()
    want = [line for *_, result in cases(oracle, False) for line in ('begin', str(result))]
    if output != want:
        raise ValueError((output, want))
    print(exe.parent.name, len(want)//2, 'batches + field and boundary checks OK')


def measure(exe, oracle):
    # Terminal stdout is line-buffered. Time batches between two line
    # notifications, not individual lookups. Exclude loading and startup.
    master, slave = pty.openpty()
    stream = os.fdopen(master, 'rb', buffering=0)

    def line():
        if not select([stream], [], [], 30)[0]:
            raise TimeoutError('missing batch marker')
        return stream.readline().strip()

    rows = []
    with stream, os.fdopen(slave, 'wb') as out, sp.Popen([exe, 'bench'], stdout=out) as p:
        try:
            for n, task, sample, layout, reps, expected in cases(oracle, True):
                if line() != b'begin':
                    raise ValueError('batch alignment')
                start = time.perf_counter_ns()
                value = line()
                elapsed = time.perf_counter_ns()-start
                if int(value) != expected:
                    raise ValueError((n, task, sample, layout, value, expected))
                rows.append((n, task, sample, layout, reps, elapsed, expected))
            if p.wait(timeout=10) != 0 or select([stream], [], [], 0)[0]:
                raise ValueError('unexpected termination or extra output')
        finally:
            if p.poll() is None:
                p.kill()
    return rows


def main():
    if len(sys.argv) != 2:
        raise SystemExit('python3 -B research/probes/search/check.py .work/sdk')
    cli = Path(sys.argv[1]).resolve()/'bin/naxus'
    sp.run([cli, 'check'], cwd=ROOT, check=True)
    oracle = {n: reference(n, False) for n in SIZES}
    for mode in ('debug', 'release'):
        flags = [] if mode == 'debug' else ['--release']
        sp.run([cli, 'build', *flags], cwd=ROOT, check=True)
        exe = ROOT/'out'/mode/'search-probe'
        validate(exe, oracle)
    oracle = {n: reference(n, True) for n in SIZES}
    rows = measure(exe, oracle)
    path = ROOT/'out'/'samples.csv'
    with path.open('w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(('n','task','round','layout','reps','batch_ns','result'))
        writer.writerows(rows)
    samples = defaultdict(list)
    for n, task, sample, layout, reps, elapsed, _ in rows:
        if sample >= 3:
            samples[n,task,layout].append(elapsed/reps)
    print('Release median ns/op (12 rounds after 3 warmups), row / column / group128')
    for n in SIZES:
        for task in TASKS:
            print(n, task, *(round(statistics.median(samples[n,task,layout]), 2)
                            for layout in LAYOUTS))
    print('minimum measured batch (ns)', min(r[5] for r in rows if r[2]>=3))


if __name__ == '__main__':
    main()
