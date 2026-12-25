"""Measure allocation with a fixed logical dataset after every update cycle."""
from bisect import bisect_left, insort
import csv
from pathlib import Path
import random
from tempfile import TemporaryDirectory

from check import N, PROJECT, dataset, native, payload, validate, write_oracle
from layout import SLOT, Store, create, occupied, unpack_page


class BestFit(Store):
    # Rebuild an in-memory free-space directory. No persistent directory or WAL.
    def __enter__(self):
        super().__enter__()
        self.free = {}
        self.order = []
        for page in range(self.pages):
            self.track(page, unpack_page(self.read(self.data, page)))
        return self

    def track(self, page, records):
        if page in self.free:
            old = self.free[page], page
            i = bisect_left(self.order, old)
            assert self.order[i] == old
            self.order.pop(i)
        self.free[page] = self.size - occupied(records)
        insort(self.order, (self.free[page], page))

    def put_page(self, page, records):
        super().put_page(page, records)
        self.track(page, records)

    def destination(self, page, width):
        i = bisect_left(self.order, (width + SLOT.size, 0))
        if i == len(self.order):
            self.pages += 1
            return self.pages - 1, []
        _, dest = self.order[i]
        assert dest != page
        return dest, unpack_page(self.read(self.data, dest))


def run(kind, fill, policy, writer):
    size = 8192
    rows = dataset(kind)
    rng = random.Random(2904)
    moves = written = 0
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        create(root, 'row', size, fill, rows)
        with policy(root, 'row', size) as st:
            start = st.file_bytes()
            setup = st.read_bytes
            for cycle in range(1, 9):
                ids = rng.sample(range(N), 1024)
                expanded = rows.copy()
                st.reset()
                for rid in ids:
                    meta, body = rows[rid]
                    larger = payload(rid % 256, len(body)+512)
                    expanded[rid] = meta, larger
                    st.replace_body(rid, larger)
                moves += st.moves
                written += st.written
                validate(st, expanded)
                st.reset()
                for rid in ids:
                    st.replace_body(rid, rows[rid][1])
                moves += st.moves
                written += st.written
                validate(st, rows)
                assert written == 2048*cycle*size + (size+12)*moves
                end = st.file_bytes()
                writer.writerow((kind, fill, policy.__name__, cycle, start, end,
                                 setup, moves, written))
        with Store(root, 'row', size) as reopened:
            validate(reopened, rows)
            write_oracle(reopened, rows)
        native(root, 'release')
        print('OK', kind, fill, policy.__name__, start, end, moves, written)


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('run without -O')
    with (PROJECT/'out'/'reuse.csv').open('w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(('body','fill','policy','cycle','before_B','after_B',
                         'setup_read_B','moves','written_B'))
        for kind in ('short','long'):
            for fill in (90,100):
                for policy in (Store,BestFit):
                    run(kind,fill,policy,writer)
                    f.flush()
