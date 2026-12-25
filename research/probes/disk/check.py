"""Run storage layout experiments on throwaway files. No existing DB required."""
import csv
from contextlib import ExitStack
from pathlib import Path
import random
from statistics import median
from struct import pack
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from layout import DEAD, ENTRY, MODES, SLOT, Store, create

PROJECT = Path(__file__).resolve().parent
N = 8192
PROFILES = ('debug', 'release')
PATTERN = bytes(range(256))*16
FIELDS = ('body', 'page', 'fill', 'mode', 'phase', 'sample', 'task', 'ops',
          'ns', 'read', 'written', 'moves', 'stored')


def payload(seed, length):
    data = PATTERN[seed:seed+length]
    assert len(data) == length
    return data


def dataset(kind):
    rng = random.Random(2902)
    bounds = (32,160) if kind == 'short' else (768,3072)
    rows = []
    for rid in range(N):
        meta = (rng.randrange(64), rng.randrange(1_000_000), rid % 31, 42+rid)
        rows.append((meta, payload(rid % 256, rng.randint(*bounds))))
    return rows


def operations(rows):
    rng = random.Random(2903)
    # Alternate a hot set of 128 IDs with scattered IDs. Repeat on the same rows.
    ids = rng.sample(range(N), 512)
    for turn in range(4):
        for rid in ids:
            meta, body = rows[rid]
            counter = meta[2] + 1
            rows[rid] = (meta[:2] + (counter, meta[3]), body)
            yield 'counter', turn, rid, counter
        for rid in ids[:128] + rng.sample(range(N), 384):
            meta, body = rows[rid]
            length = min(3800, len(body)+384) if turn % 2 == 0 else max(0, len(body)-192)
            new = payload((rid+turn+1) % 256, length)
            rows[rid] = (meta, new)
            yield 'body', turn, rid, new
    for rid in rng.sample(range(N), 512):
        rows[rid] = None
        yield 'delete', 0, rid, None


def write_oracle(store, rows):
    with (store.root/'expected.bin').open('wb') as f:
        f.write(pack('<III', store.size, MODES.index(store.mode), N))
        for row in rows:
            if row is None:
                f.write(bytes(28))
            else:
                meta, body = row
                f.write(pack('<7I', 1, *meta, len(body), body[0] if body else 0))


def native(root, profile, code=0):
    p = sp.run([PROJECT/'out'/profile/'disk-probe'], cwd=root,
               capture_output=True, timeout=45)
    if p.returncode != code or p.stdout or p.stderr:
        raise ValueError((root, profile, p.returncode, code, p.stdout, p.stderr))


def negative(st):
    # Corrupt an actual live row even if earlier rows were deleted or moved.
    root = st.root
    index = (root/'index.bin').read_bytes()
    data = (root/'data.bin').read_bytes()
    for rid, (_, page, slot) in enumerate(ENTRY.iter_unpack(index)):
        if page == DEAD:
            continue
        pos, width = SLOT.unpack_from(data, page*st.size+8+4*slot)
        if width > (20 if st.mode == 'row' else 4):
            last = page*st.size + pos + width - 1
            break
    else:
        raise AssertionError('missing live body')
    cases = [('index.bin',0,3), ('data.bin',4,4), ('data.bin',last,4),
             ('index.bin',None,2), ('data.bin',None,5)]
    if st.mode != 'row':
        cases.append(('meta.bin',rid*(16 if st.mode=='split' else 4),3))
    for name, offset, code in cases:
        path = root/name
        original = path.read_bytes()
        damaged = bytearray(original)
        if offset is None:
            damaged.pop()
        else:
            damaged[offset] ^= 1
        try:
            path.write_bytes(damaged)
            for profile in PROFILES:
                native(root, profile, code)
        finally:
            path.write_bytes(original)


def validate(st, rows):
    assert st.get(0, True) is None and st.get(2*N+1, False) is None
    for rid, row in enumerate(rows):
        assert st.get(2*rid+1, True) == row, (st.mode, rid)
        assert st.get(2*rid+2, True) is None
    for filtered in (False, True):
        values = [r[0][1] for r in rows if r and (not filtered or r[0][0]==7)]
        assert st.aggregate(filtered) == (len(values), sum(values))


def timed(stores, rows, phase, emit):
    sample_ids = random.Random(613).sample([i for i,x in enumerate(rows) if x], 512)
    keys = [2*i+1 for i in sample_ids]
    for task in ('full', 'metadata', 'sum', 'filter_sum'):
        if task in ('full', 'metadata'):
            whole = task == 'full'
            want = [rows[i] if whole else rows[i][0] for i in sample_ids]
            ops = len(keys)
        else:
            filtered = task == 'filter_sum'
            values = [r[0][1] for r in rows if r and (not filtered or r[0][0]==7)]
            want = len(values),sum(values)
            ops = 1
        for sample in range(-2,9):
            for i in range(3):
                st = stores[(i+sample) % 3]
                st.reset()
                start = perf_counter_ns()
                if ops == 1:
                    result = st.aggregate(filtered)
                else:
                    result = [st.get(k, whole) for k in keys]
                ns = perf_counter_ns()-start
                assert result == want
                del result
                if sample >= 0:
                    emit(st,phase,sample,task,ops,ns)


def experiment(kind, size, fill, writer):
    original = dataset(kind)
    final = original.copy()
    changes = list(operations(final))
    stats = {}

    def emit(st, phase, sample, task, ops, ns):
        writer.writerow((kind,size,fill,st.mode,phase,sample,task,ops,ns,
                         st.read_bytes,st.written,st.moves,st.file_bytes()))
        if phase == 'before' and fill == 90 and size == 8192:
            stats.setdefault((st.mode,task), []).append(ns/ops/1000)

    with TemporaryDirectory() as tmp:
        def open_all(stack):
            return [stack.enter_context(Store(Path(tmp)/mode, mode, size)) for mode in MODES]

        for mode in MODES:
            root = Path(tmp)/mode
            root.mkdir()
            create(root, mode, size, fill, original)
        with ExitStack() as stack:
            stores = open_all(stack)
            for st in stores:
                validate(st,original)
            timed(stores, original, 'before', emit)
            for task, turn in [(k,t) for t in range(4) for k in ('counter','body')] + [('delete',0)]:
                todo = [(rid,v) for k,t,rid,v in changes if k==task and t==turn]
                assert len(todo)==512
                for i in range(3):
                    st = stores[(i+turn)%3]
                    st.reset()
                    start = perf_counter_ns()
                    for rid, v in todo:
                        if task == 'counter':
                            st.set_counter(rid,v)
                        else:
                            st.replace_body(rid,v)
                    emit(st,'mutate',turn,task,len(todo),perf_counter_ns()-start)
        with ExitStack() as stack:
            stores = open_all(stack)
            for st in stores:
                validate(st,final)
                write_oracle(st,final)
            timed(stores,final,'after',emit)
        for st in stores:
            for profile in PROFILES:
                native(st.root,profile)
            if kind=='short' and size==8192 and fill==90:
                negative(st)
        if stats:
            for k,v in stats.items():
                print(kind, *k, round(median(v),2),'us')
        print('OK',kind,size,fill,'all layouts')


def main():
    if not __debug__ or len(sys.argv)!=2:
        raise SystemExit('python3 -B research/probes/disk/check.py .work/sdk (without -O)')
    cli = Path(sys.argv[1]).resolve()/'bin/naxus'
    sp.run([cli,'check'],cwd=PROJECT,check=True)
    for profile in PROFILES:
        flags = [] if profile=='debug' else ['--release']
        sp.run([cli,'build',*flags],cwd=PROJECT,check=True)
    path = PROJECT/'out'/'disk.csv'
    with path.open('w',newline='') as f:
        w = csv.writer(f)
        w.writerow(FIELDS)
        for kind in ('short','long'):
            for size in (8192,4096,16384):
                for fill in (90,100):
                    experiment(kind,size,fill,w)
                    f.flush()
    print('results',path)


if __name__ == '__main__':
    main()
