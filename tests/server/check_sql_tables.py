"""SQL DDL, DML, inspection and restarts across CLI, direct API and PostgreSQL."""
from collections import Counter
import json
import fcntl
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from tests.server.sql_fixture import READ, WRITE, ADMIN, Database, execute, run, send
from tools.build.build import ROOT

BINS = 'CREATE TABLE bins (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL);'
RATES = 'CREATE TABLE rates (id INTEGER PRIMARY KEY, points INTEGER NOT NULL);'
ADD = 'INSERT INTO bins VALUES (1, 7);'


def contents(path):
    return {p.relative_to(path): p.read_bytes() for p in path.rglob('*') if p.is_file()}


def initialization(exe):
    with TemporaryDirectory() as tmp:
        db = Database(exe, Path(tmp)/'new')
        db.init()
        before = contents(db.path)
        db.init(code=1)
        run([*db.args, 'serve', '--admin-key-fd', '0'], READ*2, 1)
        assert contents(db.path) == before
        for bad in (b'', b'NXSQL003'+before[Path('SQL_FORMAT')][8:],
                    b'NXSQL002'+bytes(8), b'NXSQL001'+bytes(8)):
            (db.path/'SQL_FORMAT').write_bytes(bad)
            saved = contents(db.path)
            run([*db.args, 'serve'], READ, 1)
            assert contents(db.path) == saved
        for name in ('unknown', 'tree.nxb', 'CURRENT'):
            other = Path(tmp)/name
            other.mkdir(mode=0o700)
            (other/name).write_bytes(b'NXA3'+bytes(96))
            saved = contents(other)
            wrong = Database(exe, other)
            wrong.init(code=1)
            run([*wrong.args, 'serve'], READ, 1)
            assert contents(other) == saved


def check(db, pg):
    db.init()
    with db.serve():
        duplicate = run([*db.args, 'serve'], READ, 1)
        assert duplicate.stderr == b'BUSY\n'
        locked = os.open(db.path/'data', os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(locked, fcntl.LOCK_EX)
            assert db.cli(BINS, ADMIN, 1)['error']['code'] == 'BUSY'
        finally:
            os.close(locked)
        empty = db.cli(r'\dt')
        assert empty['rows'] == [] and empty['generation']['seq'] == '0'
        assert db.cli('SELECT * FROM bins', READ, 1)['error']['code'] == 'UNKNOWN_TABLE'
        assert db.cli('SELECT * FROM articles', READ, 1)['error']['code'] == 'UNKNOWN_TABLE'
        with db.api(ADMIN) as f:
            assert send(f, dict(v=4, id='1', op='inspect')) == empty | {'v':4}
            assert execute(f, BINS)['command'] == 'CREATE TABLE'
            assert execute(f, 'SELECT * FROM bins;') == db.cli('SELECT * FROM bins;') | {'v':3}
            first = db.cli('SELECT * FROM bins;')
            assert first['rows'] == [] and [c['name'] for c in first['columns']] == ['id','qty']
            assert run([*db.args, '-c', 'SELECT * FROM bins'], READ).stdout == b'id | qty\n(0 rows)\n'
            assert db.cli(ADD, WRITE)['affected'] == 1
            stream = b'INSERT INTO bins VALUES (2, 0);\n'+RATES.encode()+b'\n\\dt\n\\q\n'
            out = run([*db.args, '--json'], ADMIN+stream)
            inserts, create, info = map(json.loads, out.stdout.splitlines())
            assert inserts['affected'] == 1 and create['command'] == 'CREATE TABLE'
            assert info['rows'] == [[1,'bins'],[2,'rates']]
            assert execute(f, 'INSERT INTO rates VALUES (1, -3);')['generation']['seq'] == '5'
            assert send(f, dict(v=4, id='1', op='inspect', table='bins')) == db.cli(r'\d bins') | {'v':4}
            assert db.cli(r'\d bins')['rows'] == [
                [1,1,'id','INTEGER',False,True], [1,2,'qty','INTEGER',False,False]]
            for sql in (BINS, ADD, 'INSERT INTO bins VALUES (2, 0);', RATES,
                        'INSERT INTO rates VALUES (1, -3);'):
                pg.sql(sql)
            for sql in ('SELECT id, qty FROM bins;', 'SELECT * FROM rates;'):
                got = db.cli(sql)
                assert got == execute(f, sql) | {'v':5}
                assert Counter(map(tuple,got['rows'])) == Counter(
                    tuple(map(int, line.split('|'))) for line in pg.sql(sql).splitlines())
            assert execute(f, 'SELECT qty, id, qty FROM BINS WHERE ID = 1;')['rows'] == [[7,1,7]]
        snapshot = db.state()
    with db.serve():
        assert snapshot == db.state()
        assert sorted(db.cli('SELECT id, qty FROM bins;')['rows']) == [[1,7],[2,0]]
        assert db.cli('SELECT * FROM rates;')['rows'] == [[1,-3]]
        stream = b'SELECT * FROM bins;\n\\d rates\n\\q\n'
        plain = run(db.args, READ+stream).stdout
        assert sorted(plain.splitlines()[1:3]) == [b'1 | 7', b'2 | 0']
        assert b'(2 rows)' in plain and b'points | INTEGER | false | false' in plain
        failed = [
            (BINS, ADMIN, 'DUPLICATE_TABLE'), (BINS, WRITE, 'PERMISSION_DENIED'),
            (ADD, READ, 'PERMISSION_DENIED'), (ADD, WRITE, 'DUPLICATE_KEY'),
            ('INSERT INTO missing VALUES (1)', READ, 'PERMISSION_DENIED'),
            ('INSERT INTO missing VALUES (1)', WRITE, 'UNKNOWN_TABLE'),
            ('INSERT INTO bins VALUES (NULL,1)', WRITE, 'NOT_NULL'),
            ('INSERT INTO bins VALUES (4,NULL)', WRITE, 'NOT_NULL'),
            ('INSERT INTO bins VALUES (1)', WRITE, 'COLUMN_COUNT_MISMATCH'),
            ('INSERT INTO bins VALUES (4,2147483648)', WRITE, 'NUMERIC_OUT_OF_RANGE'),
            ('INSERT INTO bins VALUES (-2147483649,1)', WRITE, 'NUMERIC_OUT_OF_RANGE'),
            ('INSERT INTO bins (id,qty) VALUES (4,1)', WRITE, 'UNSUPPORTED'),
            ('INSERT INTO bins VALUES (4,1); SELECT 1;', WRITE, 'SYNTAX_ERROR'),
            ('CREATE TABLE bad (id INTEGER)', ADMIN, 'INVALID_DEFINITION'),
            ('CREATE TABLE bad (id INTEGER PRIMARY KEY, ID INTEGER)', ADMIN, 'DUPLICATE_COLUMN'),
            ('CREATE TABLE bad (id INTEGER PRIMARY KEY, x INTEGER PRIMARY KEY)', ADMIN,'INVALID_DEFINITION'),
            ('CREATE TABLE bad (id TEXT PRIMARY KEY)', ADMIN, 'UNSUPPORTED'),
            ('CREATE TABLE '+('a'*64)+' (id INTEGER PRIMARY KEY)', ADMIN, 'LIMIT_EXCEEDED'),
            ('SELECT unknown FROM bins', READ, 'UNKNOWN_COLUMN'),
            ('SELECT * FROM bins ORDER BY id', READ, 'UNSUPPORTED'),
            (r'\d none', READ, 'UNKNOWN_TABLE')]
        with db.api(ADMIN) as f:
            assert send(f, dict(v=3,id='old',op='execute',sql='SELECT * FROM bins WHERE qty=0'))['error']['code']=='UNSUPPORTED'
            # v2 keeps the old grammar even when the server advertises v3.
            for sql in ('INSERT INTO bins VALUES (4,1),(5,2)', 'UPDATE bins SET qty = 5',
                        'DELETE FROM bins', 'BEGIN', 'COMMIT', 'ROLLBACK',
                        'INSERT INTO bins VALUES (4,1) RETURNING id'):
                reply = send(f, dict(v=2, id='1', op='execute', sql=sql))
                assert reply['v'] == 2 and reply['error']['code'] == 'UNSUPPORTED', reply
            assert send(f, dict(v=2, id='1', op='inspect')) == snapshot[0] | {'v': 2}
            for sql, key, code in failed:
                got = db.cli(sql, key, 1)
                assert got['error']['code'] == code, (sql,got)
                assert execute(f, 'select 1')['ok']
                assert send(f, dict(v=4, id='1', op='inspect')) == snapshot[0] | {'v':4}
            assert db.state() == snapshot
        db.cli('create table t3 (nullable INTEGER NULL, pk INTEGER PRIMARY KEY, n INTEGER)', ADMIN)
        for i in (2147483647, -2147483648, 0, -1):
            db.cli(f'insert into T3 values (null,{i},-2147483648)', WRITE)
        assert db.cli('select pk from t3 where pk=-2147483648')['rows'] == [[-2147483648]]
        assert db.cli('select pk from t3 where pk=3')['rows'] == []
        assert db.cli('select nullable,n from t3')['rows'] == [[None,-2147483648]]*4
        db.cli('create table solo (a integer primary key)', ADMIN)
        db.cli('insert into solo values (0)', WRITE)
        assert db.cli('select * from solo')['rows'] == [[0]]
        assert run([*db.args, '-c', 'select * from t3 where pk=-1'], READ).stdout.endswith(
            b'NULL | -1 | -2147483648\n(1 row)\n')
    with db.serve():
        assert db.cli('select * from t3 where pk=0')['rows'] == [[None,0,-2147483648]]
        assert db.cli('select * from solo')['rows'] == [[0]]
        assert [3,'t3'] in db.cli(r'\dt')['rows']
    pg.sql('DROP TABLE bins,rates')


def limits(db):
    db.init()
    definition = 'CREATE TABLE wide (id INTEGER PRIMARY KEY,' + ','.join(
        f'f{i} INTEGER' for i in range(127))
    with db.serve(), db.api(ADMIN) as f:
        assert execute(f, definition+',extra INTEGER)')['error']['code'] == 'LIMIT_EXCEEDED'
        assert execute(f, definition+')')['ok']
        for i in range(48):
            values = ','.join([str(i)]+['-2147483648']*127)
            assert execute(f, f'insert into wide values ({values})')['ok']
        result = execute(f, 'select * from wide')
        assert result['error']['code'] == 'LIMIT_EXCEEDED' and 'rows' not in result
        assert execute(f, 'select * from wide where id=47')['rows'] == [[47]+[-2147483648]*127]
        assert len(execute(f, 'select id from wide')['rows']) == 48


if __name__ == '__main__':
    with cluster() as pg:
        for mode in ('debug', 'release'):
            exe = ROOT/'out'/mode/'naxus-dbms'
            initialization(exe)
            with TemporaryDirectory() as tmp:
                check(Database(exe,tmp), pg)
            with TemporaryDirectory() as tmp:
                limits(Database(exe,tmp))
            print(mode, 'SQL init, DDL/DML, PG, restart, roles, limits, rejection invariants OK')
