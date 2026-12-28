"""One-shot preview capacity, absolute deadlines and exclusive reclamation."""
import fcntl
import json
import os
from pathlib import Path
import signal
import struct
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import time

from tests.concurrency.check_sql_branch import image, setup
from tests.recovery.sql_transactions import frame
from tests.server.check_sql_preview import check, cli, direct, pool, request
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, receive, run, wait_for
from tools.build.sql import ROOT, build

SETUP = ['create table shelves(k integer primary key, qty integer)',
         'insert into shelves values (4,7),(6,7),(9,null)',
         'create index qty_key on shelves(qty)']
EDIT = 'update shelves set qty=8 where k=4'
LOOK = 'select k,qty from shelves'
CAP = 64*1024*1024


def start(f, text=EDIT, **options):
    f.write(frame(request(text, **options)))
    f.flush()


def pids(gate):
    wait_for(lambda: gate.exists() and gate.stat().st_size)
    return tuple(map(int, gate.read_text().split()))


def command(db, text, *options):
    script = db.path.parent/'test.sql'
    script.write_text(text)
    return [*db.args, '--json', '--sandbox', '-f', script, *map(str, options)]


def limited(db, text, error, *options, key=ADMIN):
    rc = 2 if error == 'OUTCOME_UNKNOWN' else int(bool(error))
    p = run(command(db, text, *options), key, rc)
    assert not p.stderr
    return check(json.loads(p.stdout), error)


def released(db, before):
    wait_for(lambda: not pool(db).exists())
    with next((db.path/'data').glob('nodes.*')).open('rb') as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert contents(db.path) == before


def private_group(db, fault, gate, before):
    # A second setpgid from the worker used to close the session on EPERM.
    # Inspect the real groups after BEGIN and while writing the private WAL.
    first = gate.parent/'begin'
    with fault.serve(NX_PREVIEW_DENY_GROUP='worker', NX_PREVIEW_GATE=str(first),
                     NX_PREVIEW_PEAK=str(gate)) as server, fault.api(WRITE) as f:
        start(f, EDIT+';'+LOOK, singleTransaction=True, diff=True, details=True, timeoutMs=5000)
        worker, guard = pids(first)
        assert os.getpgid(server.pid) == os.getpgid(guard) != worker
        assert os.getpgid(worker) == worker
        first.unlink()
        engine, owner = pids(gate)
        assert os.getpgid(engine) == os.getpgid(owner) == owner == worker
        gate.unlink()
        reply = check(receive(f), None)
        assert reply['completedStatements'] == 2 and reply['confirmedCommits'] == 1
        assert sorted(reply['results'][2]['rows']) == [[4, 8], [6, 7], [9, None]]
        assert reply['details']['changedCells'] == 1 and not f.read(1)
    released(db, before)
    # Without the guard's assignment no SQL or WAL admission is allowed.
    with fault.serve(NX_PREVIEW_DENY_GROUP='guard', NX_BULK_KILL='wal-sync'):
        error = direct(fault, EDIT, WRITE, 'STORAGE_ERROR')
        assert error['completedStatements'] == error['confirmedCommits'] == 0
        assert 'sourceGeneration' not in error
        assert sorted(fault.cli(LOOK)['rows']) == [[4, 7], [6, 7], [9, None]]
    released(db, before)
    print('private worker and engine group, worker EPERM and guard refusal OK')


def capacity(db, fault, gate, before):
    # Independently total regular-file lengths just before head replacement.
    with fault.serve(NX_PREVIEW_PEAK=str(gate)), fault.api(WRITE) as f:
        start(f)
        pids(gate)
        files = contents(pool(db))
        sizes = {p.name: len(data) for p, data in files.items()}
        assert len(sizes) == 6 and sizes['lease'] and sizes['tree.nxb']
        assert len([n for n in sizes if n.startswith('.bulk.')]) == 1
        assert len([n for n in sizes if n.startswith('nodes.')]) == 1
        assert sorted([sizes['a'], sizes['b']])[0] == 0
        log = next(data for data in files.values() if data.startswith(b'NWR5'))
        assert len(log) == 48+int.from_bytes(log[32:36], 'big')
        peak = sum(sizes.values())
        initial = sizes['lease']+sizes['tree.nxb']
        gate.unlink()
        check(receive(f), None)
    released(db, before)
    with db.serve():
        for key in READ, WRITE, ADMIN:
            direct(db, LOOK, key, maxBytes=initial)
            direct(db, LOOK, key, 'LIMIT_EXCEEDED', maxBytes=initial-1)
            limited(db, LOOK, None, '--max-bytes', initial, key=key)
            limited(db, LOOK, 'LIMIT_EXCEEDED', '--max-bytes', initial-1, key=key)
        for key in WRITE, ADMIN:
            for extra, error in [(0, None), (-1, 'LIMIT_EXCEEDED')]:
                a = direct(db, EDIT, key, error, maxBytes=peak+extra)
                b = limited(db, EDIT, error, '--max-bytes', peak+extra, key=key)
                assert a['confirmedCommits'] == b['confirmedCommits'] == int(not error)
                if error:
                    assert a['error']['statement'] == b['error']['statement'] == 1
        # One suffix spans all commits. A later failure stops the file.
        text = EDIT+';\nupdate shelves set qty=9 where k=4;drop table shelves'
        r = direct(db, text, error='LIMIT_EXCEEDED', maxBytes=peak, diff=True, details=True)
        assert r['completedStatements'] == r['confirmedCommits'] == 1
        assert r['error']['statement'] == r['error']['line'] == 2
        assert 'details' not in r
        failed = direct(db, EDIT, error='LIMIT_EXCEEDED', maxBytes=peak-1, singleTransaction=True)
        assert failed['completedStatements'] == 1 and not failed['confirmedCommits']
        assert limited(db, EDIT, None, '--single-transaction', '--max-bytes', peak)['confirmedCommits'] == 1
        direct(db, EDIT, READ, 'PERMISSION_DENIED', maxBytes=peak)
        direct(db, EDIT, maxBytes=CAP, timeoutMs=300000)
        limited(db, EDIT, None, '--timeout-ms', 300000, '--max-bytes', CAP)
        for field, flag, maximum in [('timeoutMs', '--timeout-ms', 300000),
                                     ('maxBytes', '--max-bytes', CAP)]:
            for value in (0, -1, True, 1.5, '1', None, maximum+1, 2**63):
                direct(db, EDIT, error='INVALID_INPUT', **{field: value})
                run(command(db, EDIT, flag, value), ADMIN, 1)
            run(command(db, EDIT, flag, 50, flag, 60), ADMIN, 1)
            run([*db.args, '-c', EDIT, flag, '50'], ADMIN, 1)
            with db.api(ADMIN) as f:
                start(f, more=True)
                f.write(frame(dict(v=6, op='previewPart', id='1', sql=';', offset=len(EDIT),
                                   **{field: 1})))
                f.flush()
                check(receive(f), 'INVALID_INPUT')
        released(db, before)
    with fault.serve(NX_PREVIEW_NO_SPACE='1'):
        direct(fault, LOOK, READ, 'LIMIT_EXCEEDED')
        released(db, before)
    # If admission happened, this injected fault would give OUTCOME_UNKNOWN.
    for opts in ({}, {'NX_PREVIEW_LOW_SPACE': '1'}):
        limit = peak if opts else peak-1
        try:
            with fault.serve(NX_BULK_KILL='wal-sync', **opts):
                direct(fault, EDIT, error='LIMIT_EXCEEDED', maxBytes=limit)
        except Exception as exc:
            exc.add_note(f"preview admission before wal-sync: peak={peak}, "
                         f"maxBytes={limit}, NX_PREVIEW_LOW_SPACE={int(bool(opts))}")
            raise
        released(db, before)
    print('initial and peak bytes', initial, peak, 'exact / one over, WAL guard, options and roles OK')


def deadlines(db, fault, gate, before):
    with db.serve(), db.api(WRITE) as f:
        start(f, timeoutMs=150, more=True)
        assert not pool(db).exists()
        r = check(receive(f), 'PREVIEW_TIMEOUT')
        assert not r['completedStatements'] and 'sourceGeneration' not in r
        assert not pool(db).exists()
    for event in 'before', 'file', 'after', 'committed', 'wal':
        print('deadline', event)
        env = {'wal': 'NX_PREVIEW_PEAK', 'committed': 'NX_PREVIEW_GATE'}.get(event, 'NX_SQL_READ_GATE')
        options = dict(timeoutMs=550, diff=True, details=True)
        if event == 'before':
            options.update(compare=[LOOK])
        if event == 'after':
            options.update(compare=['select k from added'])
        text = {'file': EDIT+';\n  '+LOOK, 'after': 'create table added(k integer primary key)'}.get(event, EDIT)
        with fault.serve(**{env: str(gate)}), fault.api(ADMIN) as f:
            began = time.monotonic()
            start(f, text, **options)
            wait_for(gate.exists)
            if event in ('wal', 'committed'):
                target, _ = pids(gate)
                os.kill(target, signal.SIGSTOP)
            r = check(receive(f), 'OUTCOME_UNKNOWN' if event == 'wal' else 'PREVIEW_TIMEOUT')
            assert .40 <= time.monotonic()-began < 4
            assert not {'comparisons', 'details'}.intersection(r)
            assert r['confirmedCommits'] == int(event in ('committed', 'file', 'after'))
            if event in ('before', 'after'):
                assert r['error']['phase'] == event and r['error']['comparison'] == 1
            if event == 'file':
                assert r['error']['statement'] == r['error']['line'] == 2 and r['error']['column'] == 3
            if event == 'wal':
                assert r['outcome'] == 'unknown' and r['error']['statement'] == 1
            gate.unlink()
            released(db, before)
    for name, code in [('NX_PREVIEW_GATE', 'PREVIEW_TIMEOUT'), ('NX_PREVIEW_PEAK', 'OUTCOME_UNKNOWN')]:
        with fault.serve(**{name: str(gate)}):
            limited(fault, EDIT, code, '--timeout-ms', 350)
            gate.unlink()
            released(db, before)
    print('deadline across upload, stopped worker/engine, SQL, before/after, admitted WAL and CLI OK')


def interrupted(db, fault, gate, before):
    # Do not release the gate. A non-cooperating process must not keep the
    # source pinned through a disconnect, SIGINT or death of its parent.
    for event in 'disconnect', 'interrupt', 'orphan':
        print('interrupt', event)
        where = 'NX_PREVIEW_GATE' if event == 'interrupt' else 'NX_PREVIEW_PEAK'
        with fault.serve(**{where: str(gate)}):
            if event == 'interrupt':
                with sp.Popen(command(fault, EDIT, '--timeout-ms', 20000),
                              stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as proc:
                    proc.stdin.write(WRITE)
                    proc.stdin.close()
                    worker, _ = pids(gate)
                    os.kill(worker, signal.SIGSTOP)
                    proc.send_signal(signal.SIGINT)
                    assert proc.wait(timeout=3) == -signal.SIGINT
            else:
                with fault.api(WRITE) as f:
                    start(f, timeoutMs=20000)
                    engine, worker = pids(gate)
                    os.kill(engine, signal.SIGSTOP)
                    if event == 'orphan':
                        os.kill(worker, signal.SIGKILL)
                        assert not f.read(1)
            released(db, before)
            gate.unlink()
            assert fault.cli(LOOK)['ok']
            direct(fault, '', READ)
    print('disconnect, CLI interrupt and orphaned engine released before deadline OK')


def recover(db, fault, gate, before):
    scratch = pool(db)
    for point in 'preview-claimed', 'preview-retiring', 'preview-retired':
        with fault.serve(NX_BULK_KILL=point), fault.api(WRITE) as f:
            start(f)
            if point == 'preview-claimed':
                assert not f.read(1)
            else:
                check(receive(f), 'CANCELLED')
        assert (scratch/('branch/lease' if point == 'preview-claimed' else 'retiring')).is_file()
        for _ in range(2):
            with db.serve():
                released(db, before)
                direct(db, LOOK, READ)
    # Kill the guard and the coordinator while the stopped engine has both
    # manifests. Only its inherited lock remains, even across listener restarts.
    first = gate.parent/'first'
    with fault.serve(NX_PREVIEW_PEAK=str(gate), NX_PREVIEW_GATE=str(first)), fault.api(WRITE) as f:
        start(f, LOOK+';'+EDIT)
        owner, guard = pids(first)
        first.unlink()
        engine, worker = pids(gate)
        os.kill(engine, signal.SIGSTOP)
        try:
            assert guard > 1 and os.getpgid(worker) == os.getpgid(engine) == worker == owner
            os.kill(guard, signal.SIGKILL)
            os.kill(worker, signal.SIGKILL)
            live = contents(scratch)
            assert any(p.name.startswith('.bulk.') for p in live)
            direct(db, LOOK, error='BUSY')
            assert contents(scratch) == live
        except BaseException:
            os.kill(engine, signal.SIGKILL)
            raise
    try:
        with db.serve():
            direct(db, LOOK, error='BUSY')
            assert contents(scratch) == live and contents(db.path) == before
            assert sorted(db.cli(LOOK)['rows']) == [[4, 7], [6, 7], [9, None]]
    finally:
        os.kill(engine, signal.SIGKILL)
        gate.unlink()
    # Retain the real lease to test refusal before any deletion. In particular,
    # a bad WAL entry must not allow deletion of tree.nxb or the other log.
    def unlocked():
        fd = os.open(scratch, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False
        finally:
            os.close(fd)
    wait_for(unlocked)
    branch = scratch/'branch'
    lease = branch/'lease'
    original = lease.read_bytes()
    outside = gate.parent/'outside'
    outside.write_bytes(b'not branch data')
    outside.chmod(0o600)
    for kind in ('unexpected', 'symlink', 'hardlink', 'lease', 'truncated', 'wrong-root',
                 'wrong-pool', 'wrong-branch', 'wrong-mode'):
        target = branch/'wal.d'/'b'
        old_log = target.read_bytes()
        if kind == 'unexpected':
            (branch/'keep').write_bytes(b'keep')
        elif kind in ('symlink', 'hardlink'):
            target.unlink()
            if kind == 'symlink':
                target.symlink_to(outside)
            else:
                os.link(outside, target)
        elif kind == 'wrong-mode':
            target.chmod(0o644)
        elif kind == 'truncated':
            lease.write_bytes(original[:32])
        else:
            offset = {'lease': 0, 'wrong-pool': 24, 'wrong-branch': 40, 'wrong-root': 56}[kind]
            copy = bytearray(original)
            copy[offset] ^= 1
            lease.write_bytes(copy)
        expected = contents(scratch)
        with db.serve():
            direct(db, EDIT, error='STORAGE_ERROR')
            assert expected == contents(scratch)
        assert contents(db.path) == before and outside.read_bytes() == b'not branch data'
        if kind == 'unexpected':
            (branch/'keep').unlink()
        elif kind in ('symlink', 'hardlink'):
            assert (target.is_symlink() if kind == 'symlink' else target.samefile(outside))
            target.unlink()
            target.write_bytes(old_log)
            target.chmod(0o600)
        elif kind == 'wrong-mode':
            target.chmod(0o600)
        else:
            lease.write_bytes(original)
    assert live == contents(scratch)
    with db.serve():
        released(db, before)
        direct(db, EDIT)
        released(db, before)
    # On the same listener, the next preview can also reclaim a stale lease.
    with fault.serve(NX_PREVIEW_GATE=str(gate)):
        with fault.api(ADMIN) as f:
            start(f)
            worker, guard = pids(gate)
            os.kill(guard, signal.SIGKILL)
            os.kill(worker, signal.SIGKILL)
            assert not f.read(1)
        wait_for(unlocked)
        gate.unlink()
        direct(db, '')
        released(db, before)
    print('lease creation, retirement, double restart, live locks, stale lease and foreign files OK')


def growth(db, fault, gate):
    control = Database(db.exe, gate.parent/'control')
    other = 'update shelves set qty=9 where k=4'
    setup(control, [*SETUP, other])
    initial = image(db.path/'data')
    with fault.serve(NX_BRANCH_GROWTH='1', NX_PREVIEW_GATE=str(gate)), fault.api(WRITE) as f:
        start(f, EDIT+';drop table shelves', diff=True)
        worker, _ = pids(gate)
        os.kill(worker, signal.SIGSTOP)
        db.cli(other, WRITE)
        r = check(receive(f), 'LIMIT_EXCEEDED')
        assert r['confirmedCommits'] == r['completedStatements'] == 1
        gate.unlink()
        assert not pool(db).exists()
    current = image(db.path/'data')
    assert current[:2] == (initial[0], initial[1]+1)
    assert current[3] == image(control.path/'data')[3]
    print('source growth detected while stopped, only independent writer persists OK')


def previous(db, old, before):
    older = Database(old, db.path)
    with older.serve():
        for option in '--max-bytes', '--timeout-ms':
            limited(db, EDIT, 'UNSUPPORTED', option, 5000)
        cli(db, EDIT)
    with db.serve():
        cli(older, EDIT, diff=True)
    released(db, before)
    # The previous, shorter lease remains recognizable by its branch inode.
    with db.serve():
        first = pool(db)
        first.mkdir(mode=0o700)
        branch = first/'branch'
        branch.mkdir(mode=0o700)
        token = image(db.path/'data')[0]
        lease = branch/'lease'
        lease.write_bytes(struct.pack('=4Q', token, token ^ 1, branch.stat().st_dev, branch.stat().st_ino))
        lease.chmod(0o600)
        direct(db, LOOK, READ)
    released(db, before)
    print('M29.9.6.3 in both directions, previous lease and no silent downgrade OK')


if __name__ == '__main__':
    old = Path(sys.argv[2]).resolve() if len(sys.argv) > 2 else None
    with TemporaryDirectory() as dest:
        build(Path(sys.argv[1]), output=Path(dest), faults=True)
        for mode in 'debug', 'release':
            print(mode)
            with TemporaryDirectory(dir='/tmp') as tmp:
                root = Path(tmp)
                db = Database(ROOT/'out'/mode/'naxus-dbms', root/'db')
                fault = Database(Path(dest)/mode/'naxus-dbms', db.path)
                setup(db, SETUP)
                before = contents(db.path)
                gate = root/'gate'
                private_group(db, fault, gate, before)
                capacity(db, fault, gate, before)
                deadlines(db, fault, gate, before)
                interrupted(db, fault, gate, before)
                recover(db, fault, gate, before)
                if old:
                    previous(db, old, before)
                growth(db, fault, gate)
