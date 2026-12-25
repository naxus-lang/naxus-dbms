"""Create Metal input from the disk experiment, or check the native output."""
import csv
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
OUT = ROOT/'out'
sys.path.insert(0, str(ROOT.parent/'disk'))
from check import N, dataset
from layout import create

SIZES = (1, 8192, 524288, 4194307, 8388608, 16777216)
METHODS = ('cpu','parallel','shared','copy')


def prepare(rows):
    OUT.mkdir(exist_ok=True)
    with TemporaryDirectory() as tmp:
        path = Path(tmp)
        create(path, 'column', 8192, 90, rows)
        (OUT/'columns.bin').write_bytes((path/'meta.bin').read_bytes())


def report(rows, paths):
    samples = {}
    for run, path in enumerate(paths):
        with open(path) as f:
            for r in csv.DictReader(f):
                key = (int(r['rows']),r['task'],r['method'],run,int(r['sample']))
                assert key not in samples
                samples[key] = r
    print('rows task cpu_us parallel_us shared_us copy_us shared_device_us')
    for n in SIZES:
        times, tail = divmod(n, N)
        for task in ('sum','filter_sum','half','all'):
            def selected(data):
                return [meta[1] for meta,_ in data if task in ('sum','all') or
                        (meta[0] == 7 if task=='filter_sum' else meta[0] < 32)]
            base, extra = selected(rows), selected(rows[:tail])
            want = (len(base)*times+len(extra), sum(base)*times+sum(extra))
            timings = []
            for method in METHODS:
                batch = [samples.pop((n,task,method,run,s))
                         for run in range(len(paths)) for s in range(16)]
                for r in batch:
                    assert (int(r['count']),int(r['sum'])) == want
                    assert int(r['wall_ns']) > 0 or (n == 1 and method == 'cpu')
                    expected = n*(4 if task == 'sum' else 8) if method=='copy' else 0
                    assert int(r['copy_B']) == expected
                # One-row CPU calls can fall below the host clock resolution.
                timings.append(None if n == 1 and method == 'cpu' else
                               median(int(r['wall_ns']) for r in batch)/1000)
                if method == 'shared':
                    device = median(int(r['device_ns']) for r in batch)/1000
            print(n,task,*('n/a' if x is None else round(x,3) for x in timings+[device]))
    assert not samples


if __name__ == '__main__':
    if not __debug__ or len(sys.argv) < 2:
        raise SystemExit('use prepare or provide CSV paths, without -O')
    rows = dataset('short')
    if sys.argv[1:] == ['prepare']:
        prepare(rows)
    else:
        report(rows, sys.argv[1:])
