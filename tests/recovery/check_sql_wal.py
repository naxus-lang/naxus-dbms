"""SQL process stops, conflicting writers and responses that cannot prove commit."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import struct
import sys
from tempfile import TemporaryDirectory

from tests.server.check_sql_tables import BINS, RATES, ADD, contents
from tests.server.sql_fixture import ADMIN, WRITE, READ, Database, request, receive, run, wait_for
from tools.build.sql import build
from tests.recovery import sql_transactions, sql_schema


def frame(obj):
    data = json.dumps(obj).encode()
    return struct.pack('>I', len(data))+data


def aborted_init(exe):
    for point in ('init-data', 'init-marker'):
        with TemporaryDirectory() as tmp:
            db = Database(exe, tmp)
            db.init(code=99, env={**os.environ, 'NX_BULK_KILL': point})
            saved = contents(db.path)
            assert not (db.path/'SQL_FORMAT').exists()
            run([*db.args, 'serve'], READ, 1)
            db.init(code=1)
            assert contents(db.path) == saved


def stopped(exe, point, sql):
    with TemporaryDirectory() as tmp:
        db = Database(exe, tmp)
        db.init()
        with db.serve():
            if sql == ADD:
                db.cli(BINS, ADMIN)
            state = db.state()
        with db.serve(NX_BULK_KILL=point):
            # tx-staged precedes the internal WAL admission signal. The SQL
            # session survives and can still prove that the write did not start.
            code = 1 if point == 'tx-staged' else 2
            error = db.cli(sql, ADMIN, code)['error']['code']
            assert error == ('INTERNAL_ERROR' if code == 1 else 'OUTCOME_UNKNOWN'), (point,error)
        with db.serve():
            if point in ('tx-staged', 'wal-half'):
                assert db.state() == state
            else:
                initial = state[0]['generation']
                expected = dict(token=initial['token'], seq=str(int(initial['seq'])+1))
                assert db.cli(r'\dt')['generation'] == expected
                assert db.cli(r'\dt')['rows'] == [[1,'bins']]
                assert db.cli(r'\d bins')['rows'] == [
                    [1,1,'id','INTEGER',False,True], [1,2,'qty','INTEGER',False,False]]
                assert db.cli('select * from bins')['rows'] == ([[1,7]] if sql == ADD else [])
                assert all(not log.stat().st_size for log in (db.path/'data/wal.d').iterdir())
                state = db.state()
        with db.serve():
            assert state == db.state()


def concurrent(db):
    db.init()
    with db.serve():
        db.cli(RATES, ADMIN)
    with db.serve(NX_SQL_BARRIER='1'):
        def barrier(except_path=None):
            return wait_for(lambda: next((f for f in db.path.glob('.writer.*') if f!=except_path), None))

        def race(one, two):
            before = db.cli(r'\dt')['generation']
            with ThreadPoolExecutor(2) as pool:
                first = pool.submit(db.cli, one, ADMIN)
                a = barrier()
                second = pool.submit(db.cli, two, ADMIN, 1)
                b = barrier(a)
                a.unlink()
                assert first.result()['before'] == before
                b.unlink()
                assert second.result()['error']['code'] == 'GENERATION_CONFLICT'
            assert int(db.cli(r'\dt')['generation']['seq']) == int(before['seq'])+1

        race(BINS, BINS)
        race(ADD, 'INSERT INTO bins VALUES (1,33)')
        race('INSERT INTO bins VALUES (2,0)', 'INSERT INTO rates VALUES (2,12)')
        assert sorted(db.cli('select * from bins')['rows']) == [[1,7],[2,0]]
        assert db.cli('select * from rates')['rows'] == []
        state = db.state()
        with db.api(WRITE) as f:
            f.write(frame(request('insert into rates values(4,7)')))
            f.flush()
            gate = barrier()
        # The socket is closed before the worker passes the WAL gate.
        gate.unlink()

    with db.serve():
        assert db.state() == state


def invalid_reply(exe):
    with TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as listener:
        db = Database(exe,tmp)
        listener.bind(str(db.endpoint))
        listener.listen()
        listener.settimeout(5)
        good = dict(v=2, id='1', ok=True, command='INSERT', affected=1, tx='idle',
                    before=dict(token='9',seq='1'), generation=dict(token='9',seq='2'))
        for patch in (dict(id='2'), dict(generation=dict(token='7',seq='2')),
                      dict(generation=dict(token='9',seq='3')), dict(affected=0),
                      dict(ok=False, error=dict(code='DUPLICATE_KEY',retryable=False))):
            with ThreadPoolExecutor(1) as pool:
                client = pool.submit(db.cli, ADD, WRITE, 2, 2)
                with listener.accept()[0] as s:
                    s.settimeout(5)
                    assert s.recv(32,socket.MSG_WAITALL) == WRITE
                    s.sendall(frame(dict(v=1,ok=True,maxVersion=2)))
                    with s.makefile('rwb') as f:
                        assert receive(f) == request(ADD)
                        s.sendall(frame(good | patch))
                        assert client.result()['error']['code'] == 'OUTCOME_UNKNOWN'
                        assert not f.read(1)
        # A known error followed by an unknown outcome must be 2, never 3.
        stream = b'select 1/0;\n'+ADD.encode()+b'\n'+ADD.encode()+b'\n'
        with ThreadPoolExecutor(1) as pool:
            client = pool.submit(run, [*db.args,'--json'], WRITE+stream, 2)
            with listener.accept()[0] as s:
                s.settimeout(5)
                assert s.recv(32,socket.MSG_WAITALL) == WRITE
                s.sendall(frame(dict(v=1,ok=True,maxVersion=2)))
                with s.makefile('rwb') as f:
                    assert receive(f)['id'] == '1'
                    s.sendall(frame(dict(v=2,id='1',ok=False,error=dict(
                        code='DIVISION_BY_ZERO',retryable=False))))
                    assert receive(f)['id'] == '2'
                    s.shutdown(socket.SHUT_WR)
                    output = client.result().stdout.splitlines()
                    assert len(output)==2 and json.loads(output[1])['error']['code']=='OUTCOME_UNKNOWN'
                    assert not f.read(1), "automatic retry or later command"


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        build(Path(sys.argv[1]), output=Path(tmp), faults=True)
        for profile in ('debug','release'):
            exe = Path(tmp)/profile/'naxus-dbms'
            aborted_init(exe)
            invalid_reply(exe)
            for point in ('tx-staged', 'wal-half', 'wal-sync', 'wal-written', 'wal-data',
                          'head', 'ready', 'renamed', 'published', 'wal-reset',
                          'reply-before', 'reply-part'):
                sql_transactions.stopped(exe,point)
                sql_schema.stopped(exe,point)
                for sql in (BINS, ADD):
                    stopped(exe,point,sql)
            sql_transactions.disconnect_and_timeout(exe)
            sql_transactions.invalid_reply(exe)
            sql_schema.invalid_ddl_reply(exe)
            sql_schema.disconnected(exe)
            print(profile, '12 schema/index and 12 multi-table stops, independent audit, timeout, disconnect and v3 replies OK')
            print(profile, '24 SQL recovery cases, interrupted init and invalid replies OK')
            with TemporaryDirectory() as root:
                concurrent(Database(exe,root))
            print(profile, 'same generation conflicts and pre-WAL disconnect OK')
