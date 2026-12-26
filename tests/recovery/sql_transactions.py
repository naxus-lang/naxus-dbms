"""Crash oracle for one SQL transaction including catalog, UPDATE, DELETE and INSERT."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import struct
from tempfile import TemporaryDirectory
import time

from tests.concurrency.check_sql_tree import row, u32
from tests.regression.check_reuse import audit
from tests.server.check_sql_tables import BINS, RATES
from tests.server.check_sql_transactions import advanced, ok
from tests.server.sql_fixture import Database, ADMIN, WRITE, receive, request, run, wait_for

EDIT = 'UPDATE bins SET qty=qty-3 WHERE id=1 RETURNING qty;'
TX = ['BEGIN;', EDIT, 'DELETE FROM bins WHERE id=2;', RATES,
      'INSERT INTO rates VALUES(1,-3),(3,5) RETURNING *;', 'COMMIT;']


def model(changed):
    """Build the expected on-disk key and value bytes independently of the SQL decoder."""
    tables = [(b'bins', b'qty', [(1,4)] if changed else [(1,7),(2,0)])]
    if changed:
        tables.append((b'rates', b'points', [(1,-3),(3,5)]))
    expected = {b'\x10': b'\1'+u32(len(tables))}
    for i,(name,field,rows) in enumerate(tables,1):
        expected[b'\x11'+name] = u32(i)
        expected[b'\x12'+u32(i)] = (b'\1\1'+bytes([len(name)])+name+b'\2\1\1\2\2id'
                                     + b'\2\1\1'+bytes([len(field)])+field)
        for k,v in rows:
            expected[row(i,k)] = b'\1\1\0'+u32(v+2**31)
    return expected


def setup(db):
    db.init()
    with db.serve():
        db.cli(BINS,ADMIN)
        db.cli('insert into bins values(1,7),(2,0)',WRITE)
        return db.state()


def stopped(exe, point):
    with TemporaryDirectory() as tmp:
        db = Database(exe,Path(tmp)/'db')
        old = setup(db)
        script = Path(tmp)/'transaction.sql'
        script.write_text('\n'.join(TX+['DELETE FROM bins;']))
        with db.serve(NX_BULK_KILL=point):
            code = 1 if point=='tx-staged' else 2
            p = run([*db.args,'--json','-f',script],ADMIN,code)
            replies = [json.loads(line) for line in p.stdout.splitlines()]
            assert len(replies)==len(TX) and all(r['ok'] for r in replies[:-1]), (point,replies)
            last = replies[-1]
            assert last['statement']==6 and last['confirmedCommits']==0
            assert last['error']==dict(code='INTERNAL_ERROR' if code==1 else 'OUTCOME_UNKNOWN',
                                       retryable=False), last
        changed = point not in ('tx-staged','wal-half')
        for restart in range(2):
            with db.serve():
                state = db.state()
                if changed:
                    assert [r['rows'] for r in state] == [
                        [[1,'bins'],[2,'rates']],old[1]['rows'],[[1,4]],
                        [[2,1,'id','INTEGER',False,True],[2,2,'points','INTEGER',False,False]],
                        [[1,-3],[3,5]]]
                    assert all(r['generation']==advanced(old[0]['generation']) for r in state)
                else:
                    assert state==old
                assert all(not p.stat().st_size for p in (db.path/'data/wal.d').iterdir())
                audit(db.path/'data',model(changed))


def frame(obj):
    data = json.dumps(obj).encode()
    return struct.pack('>I',len(data))+data


def disconnect_and_timeout(exe):
    with TemporaryDirectory() as tmp:
        db = Database(exe,tmp)
        old = setup(db)
        def gate():
            return wait_for(lambda: next(db.path.glob('.writer.*'),None))

        with db.serve(NX_SQL_BARRIER='1'):
            with db.api(ADMIN) as f:
                for stmt in TX[:-1]:
                    ok(f,stmt)
                f.write(frame(request('COMMIT',3)))
                f.flush()
                barrier = gate()
            barrier.unlink()
        with db.serve(NX_SQL_SHORT_TX='1',NX_SQL_BARRIER='1'), db.api(WRITE) as f:
            ok(f,'begin')
            ok(f,EDIT)
            f.write(frame(request('commit',3)))
            f.flush()
            barrier = gate()
            time.sleep(.65)
            barrier.unlink()
            r = receive(f)
            assert r['error']['code']=='TRANSACTION_TIMEOUT' and r['tx']=='failed', r
            ok(f,'rollback','idle')
            ok(f,'begin')
            assert not f.read(1), 'expired reader still connected'
        with db.serve():
            assert db.state()==old
            audit(db.path/'data',model(False))


def invalid_reply(exe):
    """Pending mutation loss cannot publish. Commit and autocommit loss may have published."""
    with TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as listener:
        db = Database(exe,tmp)
        listener.bind(str(db.endpoint))
        listener.listen()
        listener.settimeout(5)
        base = dict(token='8',seq='14')
        begin = dict(v=3,id='1',ok=True,tx='active',command='BEGIN',generation=base)
        edit = dict(v=3,id='2',ok=True,tx='active',command='UPDATE',generation=base,
                    outcome='pending',affected=1,columns=[dict(name='qty',type='INTEGER')],rows=[[4]])
        end = dict(v=3,id='3',ok=True,tx='idle',command='COMMIT',before=base,
                   generation=advanced(base),outcome='committed')
        auto = edit | dict(id='1',tx='idle',before=base,generation=advanced(base),outcome='committed')
        for prefix,bad,exit_code in [
            ([],auto | dict(rows=[]),2),
            ([],auto | dict(outcome='pending'),2),
            ([begin],None,1),
            ([begin],edit | dict(tx='idle'),1),
            ([begin,edit],None,2),
            ([begin,edit],end | dict(id='4'),2),
            ([begin,edit],end | dict(generation=base),2),
            ([begin,edit],end | dict(tx='active'),2),
            ([begin,edit],end | dict(before=dict(token='7',seq='14')),2),
        ]:
            commands = (['BEGIN;',EDIT,'COMMIT;'] if prefix else [EDIT])+['DELETE FROM bins;']
            with ThreadPoolExecutor(1) as pool:
                client = pool.submit(run,[*db.args,'--json'],WRITE+('\n'.join(commands)+'\n').encode(),exit_code)
                with listener.accept()[0] as s:
                    s.settimeout(5)
                    assert s.recv(32,socket.MSG_WAITALL)==WRITE
                    s.sendall(frame(dict(v=1,ok=True,maxVersion=3)))
                    with s.makefile('rwb') as f:
                        for i,reply in enumerate(prefix+[bad]):
                            q = receive(f)
                            assert q['v']==3 and q['sql'].strip()==commands[i]
                            if reply:
                                s.sendall(frame(reply))
                            else:
                                s.shutdown(socket.SHUT_WR)
                        lines = client.result().stdout.splitlines()
                        assert len(lines)==len(prefix)+1
                        error = json.loads(lines[-1])['error']
                        assert error==dict(code='OUTCOME_UNKNOWN' if exit_code==2 else 'TRANSPORT_ERROR',
                                           retryable=False),error
                        assert not f.read(1), 'client replayed or continued after losing the reply'
