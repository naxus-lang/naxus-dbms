"""Layout experiment, not a database API. Run from naxus-dbms with python3 -B."""
from pathlib import Path
from struct import pack, pack_into
from tempfile import TemporaryDirectory
import random
import subprocess as sp
import sys

PROJECT = Path(__file__).resolve().parent
SIZES = (0, 4096, 8192, 16384)
PAIR = [(b'\x01', b'\x00\xff'), (b'\x02', b'')]
GOLD = bytes.fromhex('4e584b56 0100 0200 0100 02000000 01 00ff 0100 00000000 02')


def expected(rows):
    return b''.join(pack('>II', len(k), len(v)) + k + v for k, v in rows)


def encode(rows, size):
    records = [pack('<HI', len(k), len(v)) + k + v for k, v in rows]
    if not size:
        return pack('<4sHH', b'NXKV', 1, len(rows)) + b''.join(records)
    # Slots grow from byte 16; packed records grow downwards from the end.
    # Split only records larger than a whole page payload.
    pages = []
    page = bytearray(size)
    slots, top = 0, size
    for record in records:
        while record:
            free = top - 16 - 4*(slots+1)
            if free < 6 or (free < len(record) <= size-20):
                pages.append((page, slots, top))
                page, slots, top = bytearray(size), 0, size
                free = size-20
            part, record = record[:free], record[free:]
            top -= len(part)
            page[top:top+len(part)] = part
            pack_into('<HH', page, 16+4*slots, top, len(part) | (0x8000 if record else 0))
            slots += 1
    pages.append((page, slots, top))
    for i, (page, slots, top) in enumerate(pages):
        pack_into('<4s6H', page, 0, b'NXP1', size, len(pages), i, slots, top, len(rows))
    return b''.join(p[0] for p in pages)


def tuples(n, width):
    return [(pack('>I', i), bytes([i%251])*width) for i in range(n)]


def cases():
    yield 'empty', []
    yield 'pair', PAIR
    yield 'pair-B', [(b'\x01',b'\xfe'),(b'\x03',b'')]
    yield 'boundary', [(b'\x01',bytes(4080)),PAIR[1]]
    yield 'small', tuples(256,120)
    yield 'medium', tuples(256,3000)
    yield 'wide', [(bytes(range(256)),bytes(range(256))*256)]
    yield 'limit', [(bytes([i]), bytes([i])*(65536 if i<15 else 65416)) for i in range(16)]
    rng = random.Random(2901)
    yield 'mixed', [(pack('>I',i),rng.randbytes(rng.randrange(0,7400))) for i in range(200)]
    for size in SIZES[1:]:
        for delta in (-1,0,1):
            yield f'fit{size}{delta:+}', [(b'x',bytes(size-27+delta))]


def patch(data, offset, value):
    return data[:offset]+value+data[offset+len(value):]


def bad(size):
    data = encode(PAIR,size)
    yield 'empty file', b''
    yield 'bad magic', patch(data,0,b'?')
    yield 'unknown version', patch(data,3 if size else 4,b'2')
    yield 'tail', data+b'\x00'
    yield 'missing last byte', data[:-1]
    yield 'zero key',encode([(b'',b'')],size)
    yield 'key limit',encode([(bytes(257),b'')],size)
    yield 'value limit',encode([(b'a',bytes(65537))],size)
    yield 'count limit',encode(tuples(257,0),size)
    yield 'duplicate',encode([PAIR[0],PAIR[0]],size)
    yield 'length overflow',patch(data,size-7 if size else 10,b'\xff'*4)
    over = [(bytes([i]), bytes(65536 if i<15 else 65417)) for i in range(16)]
    yield 'total limit',encode(over,size)
    if size:
        yield 'slot in directory',patch(data,16,pack('<H',16))
        yield 'slot overlap',patch(data,20,data[16:18])
        yield 'missing continuation',patch(data,19,b'\x80')
        yield 'wrong page id',patch(data,8,b'\x01')
        yield 'wrong free boundary',patch(data,12,pack('<H',size))
        wide = encode([(b'x',bytes(65536))],size)
        yield 'missing whole page',wide[:-size]
        yield 'duplicated page',wide[:size]+wide[:size]+wide[size*2:]
        yield 'truncated chain',patch(wide,19,bytes([wide[19]&127]))
    else:
        for blob in (encode([],0),GOLD):
            for end in range(len(blob)):
                yield f'cut {end}/{len(blob)}',blob[:end]


def run(probe, copier, name, data, oracle, code=0):
    with TemporaryDirectory() as d:
        root = Path(d)
        target = root/'output.bin'
        (root/'expected.bin').write_bytes(oracle)
        if not code:
            (root/'input.bin').write_bytes(data)
            sp.run([copier],cwd=root,check=True,timeout=20)
            if target.read_bytes() != data:
                raise ValueError((name,'copy mismatch'))
        else:
            target.write_bytes(data)
        result = sp.run([probe],cwd=root,capture_output=True,timeout=20)
        if result.returncode != code or result.stderr:
            raise RuntimeError((name,code,result.returncode,result.stdout,result.stderr))


def changed(a, b, block=4096):
    return sum(a[i:i+block]!=b[i:i+block] for i in range(0,max(len(a),len(b)),block))


def main():
    if len(sys.argv)!=2 or not __debug__:
        raise SystemExit('python3 -B research/probes/layout/check.py .work/sdk (without -O)')
    cli = Path(sys.argv[1]).resolve()/'bin/naxus'
    assert encode(PAIR,0) == GOLD
    assert encode([],0) == bytes.fromhex('4e584b56 0100 0000')
    assert encode(PAIR,4096)[:24] == bytes.fromhex(
        '4e585031 0010 0100 0000 0200 f00f 0200 f70f 0900 f00f 0700')
    print('case NXKV 4KiB 8KiB 16KiB')
    for name, rows in cases():
        print(name,*(len(encode(rows,s)) for s in SIZES))
    for label,delta in [('same',0),('grow16',16),('grow128',128)]:
        original = tuples(256,120)
        changes = []
        for size in SIZES:
            a = encode(original,size)
            counts = []
            for index in range(256):
                rows = original.copy()
                rows[index] = (rows[index][0],b'\xff'*(120+delta))
                counts.append(changed(a,encode(rows,size)))
            changes.append((min(counts),sum(counts)/256,max(counts)))
        print('changed 4KiB blocks (min,mean,max)',label,changes)
    sp.run([cli,'check'],cwd=PROJECT,check=True)
    for mode in ('debug','release'):
        build = [cli,'build']+(['--release'] if mode=='release' else [])
        for project in [PROJECT.parent/'io',PROJECT]:
            sp.run(build,cwd=project,check=True)
        probe = PROJECT/'out'/mode/'layout-probe'
        copier = PROJECT.parent/'io/out'/mode/'io-probe'
        good = rejected = mismatches = 0
        for size in SIZES:
            for name, rows in cases():
                run(probe,copier,(mode,size,name),encode(rows,size),expected(rows))
                good += 1
            for name, data in bad(size):
                run(probe,copier,(mode,size,name),data,expected(PAIR),2)
                rejected += 1
            # No checksum. A structurally valid value flip only fails the oracle.
            data = encode(PAIR,size)
            run(probe,copier,(mode,size,'value flip'),patch(data,size-1 if size else 16,b'\xfe'),expected(PAIR),3)
            mismatches += 1
        print(mode,'round trips',good,'structural rejects',rejected,'oracle-only mismatches',mismatches)


if __name__=='__main__':
    main()
