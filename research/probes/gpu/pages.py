"""Send the on-disk index and numeric pages unchanged to a persistent Metal process."""
from pathlib import Path
from struct import pack
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent/'disk'))
from check import dataset, operations, validate
from layout import MODES, Store, create


def fixture(kind, size, fill, mode, stream):
    rows = dataset(kind)
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        create(root, mode, size, fill, rows)
        with Store(root, mode, size) as st:
            for op, _, rid, v in operations(rows):
                if op == 'counter':
                    st.set_counter(rid, v)
                else:
                    st.replace_body(rid, v)
        with Store(root, mode, size) as st:
            validate(st, rows)
        live = [row[0] for row in rows if row]
        expected = (len(live),sum(m[1] for m in live),sum(m[2] for m in live),
                    sum(m[1] for m in live if m[0]==7))
        data = root/('data.bin' if mode=='row' else 'meta.bin')
        stream.write(pack('<4I4Q',size,MODES.index(mode),len(rows),data.stat().st_size,*expected))
        stream.write((root/'index.bin').read_bytes())
        stream.write(data.read_bytes())


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('run without -O')
    with subprocess.Popen([ROOT/'out'/'pages'],stdin=subprocess.PIPE) as p:
        for kind in ('short','long'):
            for size in (8192,4096,16384):
                for fill in (90,100):
                    for mode in MODES:
                        fixture(kind,size,fill,mode,p.stdin)
        p.stdin.close()
        if p.wait() != 0:
            raise SystemExit('Metal page verification failed')
