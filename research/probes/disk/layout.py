"""Experimental page I/O driver. Only used on temporary fixture files."""
from bisect import bisect_left
import os
from struct import Struct

MODES = ('row', 'split', 'column')
HEADER = Struct('<HHI')
SLOT = Struct('<HH')
ENTRY = Struct('<III')
META = Struct('<4I')
U32 = Struct('<I')
DEAD = 0xffffffff


def occupied(records):
    return HEADER.size + len(records)*SLOT.size + sum(map(len, records))


def page_image(number, size, records):
    buf = bytearray(size)
    top = size
    for slot, data in enumerate(records):
        if data:
            top -= len(data)
            buf[top:top+len(data)] = data
            SLOT.pack_into(buf, 8+4*slot, top, len(data))
    assert top >= 8 + 4*len(records)
    HEADER.pack_into(buf, 0, len(records), top, number)
    return buf


def get_slot(buf, slot):
    p, length = SLOT.unpack_from(buf, 8+4*slot)
    return buf[p:p+length]


def unpack_page(buf):
    return [get_slot(buf, i) for i in range(HEADER.unpack_from(buf)[0])]


def create(root, mode, size, fill, rows):
    # All layouts share the same sorted key -> (page,slot) index format.
    n = len(rows)
    assert (4*n) % size == 0 and mode in MODES
    fixed = bytearray(0 if mode == 'row' else 16*n)
    page, used, records = 0, HEADER.size, []
    with (root/'index.bin').open('xb') as ids, (root/'data.bin').open('xb') as data:
        for rid, (meta, body) in enumerate(rows):
            if mode == 'split':
                META.pack_into(fixed, 16*rid, *meta)
            if mode == 'column':
                for col, value in enumerate(meta):
                    U32.pack_into(fixed, 4*(col*n+rid), value)
            record = U32.pack(rid) + (META.pack(*meta) if mode == 'row' else b'') + body
            cost = SLOT.size + len(record)
            assert HEADER.size + cost <= size
            if records and used + cost > size*fill//100:
                data.write(page_image(page, size, records))
                page, used, records = page+1, HEADER.size, []
            ids.write(ENTRY.pack(2*rid+1, page, len(records)))
            records.append(record)
            used += cost
        data.write(page_image(page, size, records))
    (root/'meta.bin').write_bytes(fixed)


class Store:
    def __init__(self, root, mode, size):
        self.root, self.mode, self.size = root, mode, size

    def __enter__(self):
        index = list(ENTRY.iter_unpack((self.root/'index.bin').read_bytes()))
        self.keys = [key for key, _, _ in index]
        self.where = [(p, s) for _, p, s in index]
        self.n = len(index)
        self.pages = (self.root/'data.bin').stat().st_size // self.size
        self.data, self.meta, self.index = [
            os.open(self.root/(name+'.bin'), os.O_RDWR)
            for name in ('data', 'meta', 'index')]
        self.reset()
        return self

    def __exit__(self, *args):
        for fd in (self.data, self.meta, self.index):
            os.close(fd)

    def reset(self):
        self.read_bytes = self.written = self.moves = 0

    def read(self, fd, page):
        b = os.pread(fd, self.size, page*self.size)
        assert len(b) == self.size
        self.read_bytes += len(b)
        return b

    def write(self, fd, offset, data):
        n = os.pwrite(fd, data, offset)
        if n != len(data):
            raise IOError('short write')
        self.written += n

    def location(self, rid, page, slot):
        self.where[rid] = page, slot
        self.write(self.index, ENTRY.size*rid, ENTRY.pack(self.keys[rid], page, slot))

    def fixed_value(self, pos, fmt):
        page, offset = divmod(pos, self.size)
        return fmt.unpack_from(self.read(self.meta, page), offset)

    def get(self, key, with_body):
        rid = bisect_left(self.keys, key)
        if rid == self.n or self.keys[rid] != key:
            return None
        page, slot = self.where[rid]
        if page == DEAD:
            return None
        if with_body or self.mode == 'row':
            data = get_slot(self.read(self.data, page), slot)
            assert U32.unpack_from(data)[0] == rid
        if self.mode == 'row':
            meta = META.unpack_from(data, 4)
            start = 20
        elif self.mode == 'split':
            meta = self.fixed_value(16*rid, META)
            start = 4
        else:
            meta = tuple(self.fixed_value(4*(k*self.n+rid), U32)[0] for k in range(4))
            start = 4
        return (meta, data[start:]) if with_body else meta

    def aggregate(self, filtered):
        total = 0
        count = 0
        if self.mode == 'row':
            for page in range(self.pages):
                data = self.read(self.data, page)
                for slot in range(HEADER.unpack_from(data)[0]):
                    p, width = SLOT.unpack_from(data, 8+4*slot)
                    if width and (not filtered or U32.unpack_from(data, p+4)[0] == 7):
                        total += U32.unpack_from(data, p+8)[0]
                        count += 1
        elif self.mode == 'split':
            rid = 0
            for page in range(self.n*16//self.size):
                for group, value, _, _ in META.iter_unpack(self.read(self.meta, page)):
                    if self.where[rid][0] != DEAD and (not filtered or group == 7):
                        total += value
                        count += 1
                    rid += 1
        else:
            rid = 0
            stride = self.n*4//self.size
            for page in range(stride):
                groups = self.read(self.meta, page) if filtered else None
                values = self.read(self.meta, page+stride)
                for j, (value,) in enumerate(U32.iter_unpack(values)):
                    if self.where[rid][0] != DEAD and (not filtered or U32.unpack_from(groups, j*4)[0] == 7):
                        total += value
                        count += 1
                    rid += 1
        return count, total

    def set_counter(self, rid, value):
        if self.mode == 'row':
            fd = self.data
            page, slot = self.where[rid]
            buf = bytearray(self.read(fd, page))
            offset = SLOT.unpack_from(buf, 8+4*slot)[0] + 12
        else:
            fd = self.meta
            pos = 16*rid+8 if self.mode == 'split' else 4*(2*self.n+rid)
            page, offset = divmod(pos, self.size)
            buf = bytearray(self.read(fd, page))
        U32.pack_into(buf, offset, value)
        self.write(fd, page*self.size, buf)

    def put_page(self, page, records):
        self.write(self.data, page*self.size, page_image(page, self.size, records))

    def replace_body(self, rid, body):
        # None deletes. A growing row may move to the tail. No free-list or WAL.
        page, slot = self.where[rid]
        assert page != DEAD
        records = unpack_page(self.read(self.data, page))
        prefix = records[slot][:20 if self.mode == 'row' else 4]
        records[slot] = b'' if body is None else prefix + body
        if occupied(records) <= self.size:
            self.put_page(page, records)
            if body is None:
                self.location(rid, DEAD, 0)
            return
        moved, records[slot] = records[slot], b''
        self.put_page(page, records)
        dest, tail = self.destination(page, len(moved))
        tail.append(moved)
        self.put_page(dest, tail)
        self.location(rid, dest, len(tail)-1)
        self.moves += 1

    def destination(self, page, width):
        dest = self.pages-1
        tail = [] if dest == page else unpack_page(self.read(self.data, dest))
        if dest == page or occupied(tail)+SLOT.size+width > self.size:
            dest, tail = self.pages, []
            self.pages += 1
        return dest, tail

    def file_bytes(self):
        return sum(os.fstat(fd).st_size for fd in (self.index, self.meta, self.data))
