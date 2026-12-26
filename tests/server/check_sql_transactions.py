"""M29.9.3: one authenticated connection per SQL session, no hidden retries."""
from collections import Counter
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from tests.server.check_sql_tables import BINS, RATES
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, execute, request, run, send
from tools.build.build import ROOT


def ok(f, sql, state='active'):
    r = execute(f, sql)
    assert r['ok'] and r['tx'] == state and r['v'] == 3, (sql, r)
    return r


def error(f, sql, expected, state='failed'):
    r = execute(f, sql)
    assert not r['ok'] and r['tx'] == state and 'rows' not in r, (sql, r)
    assert r['error']['code'] == expected and r['error']['retryable'] is False, (sql, r)


def inspect(f, **kwargs):
    return send(f, dict(v=3, id='meta', op='inspect', **kwargs))


def advanced(before):
    return dict(token=before['token'], seq=str(int(before['seq'])+1))


def visibility(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a, db.api(READ) as b:
        base = ok(a, 'BEGIN')['generation']
        assert base['seq'] == '0' and inspect(b)['rows'] == []
        for ddl in (BINS, RATES):
            assert ok(a, ddl)['outcome'] == 'pending'
        assert inspect(a)['rows'] == [[1, 'bins'], [2, 'rates']]
        assert inspect(a, table='bins')['rows'][1][2] == 'qty'
        assert inspect(b)['rows'] == []
        error(b, 'select * from bins', 'UNKNOWN_TABLE', 'idle')
        assert ok(a, 'insert into bins values (1,7),(2,0)')['affected'] == 2
        assert ok(a, 'commit', 'idle')['generation'] == advanced(base)
        old = ok(b, 'begin')['generation']
        assert ok(a, 'begin')['generation'] == old
        for sql, rows in (
            ('update bins set qty=4 where id=1 returning id,qty', [[1,4]]),
            ('delete from bins where id=2 returning *', [[2,0]]),
            ('insert into rates values (1,-3) returning points', [[-3]]),
        ):
            r = ok(a, sql)
            assert r['outcome'] == 'pending' and r['generation'] == old
            assert r['rows'] == rows and r['affected'] == 1
        assert ok(a, 'select * from bins')['rows'] == [[1,4]]
        assert ok(a, 'select * from rates')['rows'] == [[1,-3]]
        assert sorted(db.cli('select * from bins')['rows']) == [[1,7],[2,0]]
        assert db.cli('select * from rates')['rows'] == []
        r = ok(a, 'commit', 'idle')
        assert r['before'] == old and r['generation'] == advanced(old)
        assert sorted(ok(b, 'select * from bins')['rows']) == [[1,7],[2,0]]
        assert ok(b, 'select * from rates')['rows'] == []
        assert ok(b, 'commit', 'idle')['outcome'] == 'unchanged'
        assert ok(b, 'select * from bins', 'idle')['rows'] == [[1,4]]
        assert ok(b, 'select * from rates', 'idle')['rows'] == [[1,-3]]
        state = db.state()
        for end in ('rollback', 'disconnect'):
            with db.api(ADMIN) as f:
                ok(f,'begin')
                ok(f,'create table scratch (k integer primary key)')
                ok(f,'delete from bins')
                ok(f,'insert into bins values (1,5),(-1,11)')
                ok(f,'update bins set qty=qty-2')
                ok(f,'delete from bins where id=-1')
                assert ok(f,'select * from bins')['rows'] == [[1,3]]
                assert ok(f,'select * from bins where id=-1')['rows'] == []
                if end == 'rollback':
                    ok(f,end,'idle')
            assert db.state() == state
    with db.serve():
        assert db.state() == state


def failures(db):
    with db.serve(), db.api(ADMIN) as f:
        base = db.state()
        error(f,'commit','NO_TRANSACTION','idle')
        error(f,'rollback','NO_TRANSACTION','idle')
        for stmt, code in [
            ('insert into bins values(3,2),(3,1)', 'DUPLICATE_KEY'),
            ('insert into bins values(3,2),(1,1)', 'DUPLICATE_KEY'),
            ('insert into bins values(3,2),(4,NULL)', 'NOT_NULL'),
            ('insert into bins values(3,2),(4)', 'COLUMN_COUNT_MISMATCH'),
            ('update bins set qty=null','NOT_NULL'),
            ('update bins set qty=qty/0','DIVISION_BY_ZERO'),
            ('update bins set qty=2147483647+qty','NUMERIC_OUT_OF_RANGE'),
            ('update bins set id=3','UNSUPPORTED'),
            ('update bins set qty=55, qty=6','DUPLICATE_COLUMN'),
            ('update bins set qty=missing','UNKNOWN_COLUMN'),
            ('delete from bins where qty=4','UNSUPPORTED'),
            ('delete from bins returning missing','UNKNOWN_COLUMN'),
            ('delete from bins; commit','SYNTAX_ERROR'),
            ('begin','TRANSACTION_ACTIVE'),
            ('select 2/0','DIVISION_BY_ZERO'),
        ]:
            ok(f,'begin')
            ok(f,'delete from rates')
            error(f,stmt,code)
            error(f,'select 1','TRANSACTION_ABORTED')
            error(f,'commit','TRANSACTION_ABORTED')
            assert inspect(f)['error']['code'] == 'TRANSACTION_ABORTED'
            ok(f,'rollback','idle')
        for v in (1,2):
            ok(f,'begin')
            ok(f,'delete from bins')
            assert send(f, request('select 1',v))['error']['code'] == 'UNSUPPORTED'
            error(f,'commit','TRANSACTION_ABORTED')
            ok(f,'rollback','idle')
        ok(f,'begin')
        assert send(f,request('x'*8193,3))['tx'] == 'failed'
        ok(f,'rollback','idle')
        for stmt, key in [('update missing set n=2',READ), ('delete from missing',READ),
                          ('insert into missing values(1),(2)',READ), (BINS,WRITE)]:
            with db.api(key) as client:
                ok(client,'begin')
                error(client,stmt,'PERMISSION_DENIED')
                ok(client,'rollback','idle')
        for stmt in ('delete from bins where id=90', 'update bins set qty=2 where id=-1'):
            r = db.cli(stmt+' returning *', WRITE)
            assert r['rows'] == [] and r['affected'] == 0 and r['columns']
            assert r['before'] == r['generation'] and r['outcome'] == 'unchanged'
        ok(f,'begin')
        ok(f,'commit','idle')
        assert db.state() == base
        r = db.cli('UPDATE bins SET qty=qty',WRITE)
        assert r['affected'] == 1 and r['generation'] == advanced(base[0]['generation'])


def conflict(db):
    with db.serve(), db.api(WRITE) as a, db.api(WRITE) as b:
        for target in ('bins set qty=9', 'rates set points=9'):
            g = ok(a,'begin')['generation']
            assert ok(b,'begin')['generation'] == g
            ok(a,'update bins set qty=qty+1')
            ok(b,'update '+target)
            assert ok(a,'commit','idle')['generation'] == advanced(g)
            assert ok(b,'select * from '+target.split()[0])['rows'] == [[1,9]]
            error(b,'commit','GENERATION_CONFLICT')
            ok(b,'rollback','idle')
            assert inspect(b)['generation'] == advanced(g)
        assert db.cli('select * from bins')['rows'] == [[1,6]]
        assert db.cli('select * from rates')['rows'] == [[1,-3]]


def compare(db, pg):
    with db.serve(), db.api(ADMIN) as f:
        ddl = 'create table ledger (x integer, pk integer primary key, y integer)'
        pg.sql(ddl)
        ok(f,ddl,'idle')
        for sql in [
            'insert into ledger values (1,-2147483648,2),(null,0,7),(-3,2147483647,1) returning *',
            'update ledger set x=y,y=x returning y,pk,x,y',
            'update ledger set y=-(x*3+1)/2 where pk=0 returning *',
            'update ledger set x=NULL,y=y+NULL returning x,x',
            'delete from ledger where pk=2147483647 returning pk,x',
            'delete from ledger returning *',
        ]:
            r = ok(f,sql,'idle')
            expected = Counter(tuple(int(x) if x else None for x in line.split('|'))
                               for line in pg.sql(sql).splitlines())
            assert Counter(map(tuple,r['rows'])) == expected, (sql,r,expected)
            assert r['affected'] == sum(expected.values())
        pg.sql('drop table ledger')
        # v2 identifiers must not become reserved when the CLI upgrades.
        for sql in ('create table returning (id integer primary key, set integer)',
                    'insert into returning values(1,2)'):
            r = send(f, request(sql))
            assert r['ok'] and r['v']==2 and 'outcome' not in r
        assert db.cli('update returning set set=set+1 returning set',WRITE)['rows'] == [[3]]
        assert db.cli('update returning set set=set*2',WRITE)['affected'] == 1
        assert db.cli('begin',READ,1)['error']['code'] == 'UNFINISHED_TRANSACTION'


def limits(db):
    with db.serve(), db.api(ADMIN) as f:
        ok(f,'create table mass (k integer primary key, x integer)','idle')
        items = ','.join(f'({i},{i})' for i in range(300))
        ok(f,'begin')
        assert ok(f,'insert into mass values '+items)['affected'] == 300
        assert ok(f,'update mass set x=0-x')['affected'] == 300
        ok(f,'delete from mass where k=2')
        ok(f,'insert into mass values (2,45)')
        assert ok(f,'select x from mass where k=2')['rows'] == [[45]]
        ok(f,'commit','idle')
        base = inspect(f)['generation']
        ok(f,'begin')
        for i in range(64):
            ok(f,'update mass set x=x+1 where k=2')
        error(f,'delete from mass','LIMIT_EXCEEDED')
        ok(f,'rollback','idle')
        assert inspect(f)['generation'] == base
        ok(f,'begin')
        for i in range(64):
            ok(f,'update mass set x=x+1 where k=2')
        assert ok(f,'commit','idle')['generation'] == advanced(base)
        assert ok(f,'select x from mass where k=2','idle')['rows'] == [[109]]
        base = inspect(f)['generation']
        # The rows alone fit (300 * (105 * 2 + 2) bytes), but the
        # column descriptors and the envelope exceed the frame budget.
        projection = ','.join(['x']*105)
        oversized = 'update mass set x=1 returning '+projection
        error(f,oversized,'LIMIT_EXCEEDED','idle')
        ok(f,'begin')
        ok(f,'delete from bins')
        error(f,oversized,'LIMIT_EXCEEDED')
        error(f,'commit','TRANSACTION_ABORTED')
        ok(f,'rollback','idle')
        assert ok(f,'select * from bins','idle')['rows'] == [[1,6]]
        columns = ','.join(['x']*128)
        for sql in ('delete from mass', 'update mass set x=x+2'):
            error(f,sql+' returning '+columns,'LIMIT_EXCEEDED','idle')
        ok(f,'begin')
        for i in range(16):
            ok(f,'update mass set x=x+1')
        error(f,'update mass set x=x+1','LIMIT_EXCEEDED')
        ok(f,'rollback','idle')
        assert inspect(f)['generation'] == base
        assert len(ok(f,'select k from mass','idle')['rows']) == 300
        assert ok(f,'delete from mass returning k','idle')['affected'] == 300


def files(db, directory):
    script = Path(directory)/'input.sql'

    def batch(text, code=0, single=False):
        script.write_text(text)
        args = [*db.args, '--json','-f',script.name]
        if single:
            args.append('--single-transaction')
        out = run(args, ADMIN, code, cwd=directory)
        return [json.loads(line) for line in out.stdout.splitlines()]

    with db.serve():
        script1 = '/* ; */ create table t(k integer primary key);\n-- ;\ninsert into t values(5),(6) returning *;'
        results = batch(script1,single=True)
        assert [r['command'] for r in results] == ['BEGIN','CREATE TABLE','INSERT','COMMIT']
        assert results[-1]['confirmedCommits'] == 1 and results[-1]['implicit']
        assert results[2]['rows'] == [[5],[6]]
        base = db.state()
        for statement in ('begin', 'commit', 'rollback'):
            r = batch('delete from t; /* ; */ '+statement+';',1,True)
            assert len(r)==1 and r[0]['error']['code']=='EXPLICIT_TRANSACTION'
        assert batch('delete from t; select 1/0;',1,True)[-1]['confirmedCommits'] == 0
        assert batch('begin;delete from t;',1)[-1]['error']['code'] == 'UNFINISHED_TRANSACTION'
        assert batch('begin;delete from t;rollback;')[-1]['tx'] == 'idle'
        assert db.state()==base
        r = batch('delete from t where k=6; begin; delete from t; select 1/0; commit;',1)
        assert len(r)==4 and r[-1]['statement']==4 and r[-1]['confirmedCommits']==1
        assert db.cli('select * from t')['rows']==[[5]]
        r = batch("select 'a;b';delete from t;",1)
        assert len(r)==1 and r[0]['statement']==1
        run([*db.args,'-f','-'], ADMIN+b'delete from t;',1)
        read_fd, write_fd = os.pipe()
        try:
            os.write(write_fd,READ)
            out = run([*db.args,'-f','-','--key-fd',str(read_fd)],b'select * from t',pass_fds=(read_fd,))
            assert out.stdout == b'k\n5\n(1 row)\n'
        finally:
            os.close(read_fd)
            os.close(write_fd)
        out = run(db.args, WRITE+b'begin;\ndelete from t returning *;\nrollback;\n\\q\n')
        assert b'DELETE 1 (pending)\nk\n5\n(1 row)' in out.stdout
        assert db.cli('select * from t')['rows']==[[5]]


if __name__ == '__main__':
    with cluster() as pg:
        for mode in ('debug','release'):
            with TemporaryDirectory() as tmp:
                db = Database(ROOT/'out'/mode/'naxus-dbms', Path(tmp)/'db')
                visibility(db)
                failures(db)
                conflict(db)
                compare(db,pg)
                limits(db)
                files(db,tmp)
                print(mode, 'SQL v3, visibility, conflicts, rollback, PostgreSQL, limits and files OK')
