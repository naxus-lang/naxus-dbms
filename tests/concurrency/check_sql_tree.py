"""Exercise the SQL key space directly on the shared NWR5 transaction path."""
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.concurrency.check_transactions import block, transaction
from tests.integration.check_bulk import pack
from tests.regression.check_reuse import audit
from tools.build.build import ROOT, build


def u32(n):
    return n.to_bytes(4, 'big')


def row(table, pk):
    return b'\x20' + u32(table) + u32(pk + 2**31)


def check(exe, root):
    def run(cmd, data=b'', stop=None):
        env = dict(os.environ)
        if stop:
            env['NX_BULK_KILL'] = stop
        p = sp.run([exe, cmd], input=data, capture_output=True, cwd=root, env=env, timeout=15)
        assert p.returncode == (-signal.SIGKILL if stop else 0), (cmd, stop, p.stderr)
        return p

    def view():
        p = run('tx-view', b'\x03')
        assert p.stdout == pack(sorted(model.items()))
        audit(root, model)
        for line in p.stderr.splitlines():
            info = json.loads(line)
            if 'ready' in info:
                return info['token'], info['seq']
        raise AssertionError('generation missing')

    model = {b'\x10': b'\1' + u32(0)}
    run('load-reuse', pack(model.items()))
    token, seq = view()
    assert seq == 0
    tables = [(1, b'bins'), (2, b'rates')]
    keys = [-2**31, *range(-100, 101), 2**31-1]
    names = [(b'\x11'+name, u32(i)) for i, name in tables]
    defs = [(b'\x12'+u32(i), name) for i, name in tables]
    rows = [(row(i, k), name+str(k).encode()) for i, name in tables for k in keys]
    ops = [(7, [(b'\x10', b'\1'+u32(2))]), (6, names+defs), (6, rows)]
    run('tx-commit', transaction((token, seq), *ops))
    for _, changes in ops:
        model.update(changes)
    seq += 1
    assert view() == (token, seq)
    for i, name in tables:
        bounds = [(row(i, keys[0]), row(i, keys[-1]))]
        expected = [(row(i, k), name+str(k).encode()) for k in keys]
        assert run('tx-view', b'\4'+block(pack(bounds))).stdout == pack(expected)

    for j, point in enumerate(('tx-staged', 'wal-half', 'wal-sync', 'wal-written',
                               'wal-data', 'head', 'ready', 'renamed', 'published', 'wal-reset')):
        with sp.Popen([exe, 'tx-view'], cwd=root, stdin=sp.PIPE,
                      stdout=sp.PIPE, stderr=sp.PIPE) as reader:
            try:
                ready = json.loads(reader.stderr.readline())
                assert (ready['token'], ready['seq']) == (token, seq)
                edits = [(7, [(k, v+bytes([j])) for k, v in defs])]
                for i, name in tables:
                    edits.append((7, [(row(i, 0), name+bytes([j]))]))
                run('tx-commit', transaction((token, seq), *edits), point)
                old = pack(sorted(model.items()))
                if point not in ('tx-staged', 'wal-half'):
                    for _, changes in edits:
                        model.update(changes)
                    seq += 1
                assert view() == (token, seq), point
                out, err = reader.communicate(b'\x03', timeout=10)
                assert reader.returncode == 0 and out == old, (point, err)
            finally:
                reader.kill()
    print(exe.parent.name, 'SQL mixed keys, 2 x 203 rows, 10 recovery points, pinned reader OK')


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copyfile(ROOT/'naxus.toml', project/'naxus.toml')
        shutil.copytree(ROOT/'src', project/'src')
        build(Path(sys.argv[1]), project=project, faults=True)
        for mode in ('debug', 'release'):
            with TemporaryDirectory() as db:
                check(project/'out'/mode/'kv-bulk', Path(db))
