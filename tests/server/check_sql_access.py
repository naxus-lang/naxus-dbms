"""One permission matrix for v5 sessions, the terminal, and one-shot v6 files."""
from base64 import b64encode
import json
from pathlib import Path
import socket
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import setup
from tests.server.check_sql_preview import cli, direct, pool
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, receive, request, run, send
from tools.build.sql import ROOT

ROLES = READ, WRITE, ADMIN
SETUP = ['create table stock(id integer primary key, qty integer)',
         'insert into stock values(1,7)', 'create index by_qty on stock(qty)']
LOOK = 'select qty from stock where id=1'
EDIT = 'update stock set qty=8 where id=1'
DENIED = 'PERMISSION_DENIED'
ABORTED = 'TRANSACTION_ABORTED'
MATRIX = [
    (0, LOOK, None), (0, 'explain '+LOOK, 'EXPLAIN'),
    (1, 'insert into stock values(2,null)', 'INSERT'),
    (1, EDIT, 'UPDATE'), (1, 'delete from stock where id=1', 'DELETE'),
    (2, 'create table next_stock(id integer primary key)', 'CREATE TABLE'),
    (2, 'alter table stock add column price integer', 'ALTER TABLE'),
    (2, 'drop table stock', 'DROP TABLE'),
    (2, 'create index by_id on stock(id)', 'CREATE INDEX'),
    (2, 'drop index by_qty', 'DROP INDEX'),
]


def confidential(data):
    for key in (*ROLES, b'?'*32):
        for form in (key, key.hex().encode(), key.hex().upper().encode(), b64encode(key)):
            assert form not in data, 'key in output'


def authentication(db):
    script = db.path.parent/'auth.sql'
    script.write_text(LOOK)
    for key in (b'?'*32, READ[:31]):
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(5)
            s.connect(str(db.endpoint))
            s.sendall(key)
            s.shutdown(socket.SHUT_WR)
            with s.makefile('rb') as f:
                if len(key)==32:
                    assert receive(f)==dict(v=1, ok=False, error=dict(code='AUTH_FAILED', retryable=False))
                assert not f.read(1)
        for args in (['-c', LOOK], ['-c', 'select * from missing'], ['--sandbox','-f',script]):
            p = run([*db.args,'--json',*args], key, 1)
            confidential(p.stdout+p.stderr)
            assert key not in p.stdout+p.stderr
            r = json.loads(p.stdout)
            assert set(r)=={'v','ok','error'} and not r['ok']
            assert r['error']==dict(code='AUTH_FAILED', retryable=False) and not p.stderr


def session(db, key, steps):
    # Reproduce the terminal's ids and delimiters on a separate connection.
    with db.api(key) as f:
        replies = []
        for i, (sql, error, tx) in enumerate(steps, 1):
            r = send(f, request(sql+';',5) | dict(id=str(i)))
            assert r['ok']==(error is None) and r['tx']==tx, (sql,r)
            if error:
                assert r['error']['code']==error and not r['error']['retryable'], r
                assert not {'rows','metadata','generation','plan'} & r.keys()
            replies.append(r)
    text = ''.join(sql+';\n' for sql,_,_ in steps)
    p = run([*db.args,'--json'], key+text.encode(), int(any(e for _,e,_ in steps)))
    confidential(p.stdout+p.stderr)
    assert not p.stderr and [json.loads(line) for line in p.stdout.splitlines()]==replies
    return replies


def matrix(db):
    for level,key in enumerate(ROLES):
        with db.api(key) as f:
            for cmd,extra in [(r'\dt',{}),(r'\d stock',dict(table='stock')),
                              (r'\di',dict(include=['indexes']))]:
                r = send(f,dict(v=5,id='1',op='inspect',**extra))
                assert r==db.cli(cmd,key) and r['rows']
        for required,sql,command in MATRIX:
            error = DENIED if level<required else None
            steps = [('begin',None,'active'), (sql,error,'failed' if error else 'active')]
            if error:
                steps += [(s,ABORTED,'failed') for s in (LOOK,'begin','commit')]
            steps += [('rollback',None,'idle'), (LOOK,None,'idle')]
            replies = session(db,key,steps)
            assert replies[-1]['rows']==[[7]]
            ordinary = replies[1]
            if error:
                assert ordinary['outcome']=='not_committed'
            else:
                assert ordinary.get('command')==command
                if required:
                    assert ordinary['outcome']=='pending'
                elif command:
                    assert ordinary['plan']
                else:
                    assert ordinary['rows']==[[7]]
            for execute in direct,cli:
                r = execute(db,'begin;'+sql+';rollback;'+LOOK,key,error)
                confidential(json.dumps(r).encode())
                assert r['confirmedCommits']==0
                if error:
                    assert r['completedStatements']==1 and r['error']['statement']==2
                else:
                    assert r['completedStatements']==4 and r['results'][-1]['rows']==[[7]]
                    for field in ('command','tx','outcome','affected','columns','rows','plan'):
                        assert r['results'][1].get(field)==ordinary.get(field), (sql,field,r)
        # A missing name must not be resolved before checking the required role.
        for required,sql in [(1,'delete from missing'),(2,'drop table missing')]:
            error = DENIED if level<required else 'UNKNOWN_TABLE'
            with db.api(key) as f:
                r = send(f,request(sql,5))
                assert r==db.cli(sql,key,1) and r['error']['code']==error
            for execute in direct,cli:
                execute(db,sql,key,error)


def failures(db):
    for key,sql,error in [(WRITE,'drop table stock',DENIED),
                          (ADMIN,'insert into stock values(1,5)','DUPLICATE_KEY'),
                          (ADMIN,'select 1 +','SYNTAX_ERROR')]:
        r = session(db,key,[('begin',None,'active'),(EDIT,None,'active'),
                            (sql,error,'failed'),('commit',ABORTED,'failed'),
                            ('rollback',None,'idle'),(LOOK,None,'idle')])
        assert r[1]['outcome']=='pending' and r[-1]['rows']==[[7]]
    with db.api(ADMIN) as f:
        for bad,code in [(request(LOOK,4),'UNSUPPORTED'),(request(LOOK,5)|dict(extra=1),'INVALID_INPUT')]:
            assert send(f,request('begin',5))['tx']=='active'
            assert send(f,request(EDIT,5))['outcome']=='pending'
            r = send(f,bad)
            assert r['tx']=='failed' and r['error']['code']==code
            assert send(f,request('commit',5))['error']['code']==ABORTED
            assert send(f,request('rollback',5))['tx']=='idle'
            assert send(f,request(LOOK,5))['rows']==[[7]]


def files(db):
    script = db.path.parent/'mixed.sql'
    text = EDIT+';drop table stock;delete from stock'
    script.write_text(text)
    generation = db.cli(LOOK)['generation']
    for single in True,False:
        for execute in direct,cli:
            r = execute(db,text,WRITE,DENIED,singleTransaction=single,diff=True)
            assert r['confirmedCommits']==int(not single) and r['error']['statement']==2
        assert db.cli(LOOK)['generation']==generation
        flags = ['--single-transaction'] if single else []
        p = run([*db.args,'--json','-f',script,*flags],WRITE,1)
        confidential(p.stdout+p.stderr)
        results = [json.loads(line) for line in p.stdout.splitlines()]
        assert len(results)==2+int(single)
        last = results[-1]
        assert last['statement']==2 and last['error']['code']==DENIED
        assert last['confirmedCommits']==int(not single)
        r = db.cli(LOOK)
        assert r['rows']==[[7 if single else 8]]
        assert r['generation']==generation | dict(seq=str(int(generation['seq'])+int(not single)))


if __name__ == '__main__':
    for profile in ('debug','release'):
        with TemporaryDirectory() as tmp:
            db = Database(ROOT/'out'/profile/'naxus-dbms', Path(tmp)/'db')
            setup(db,SETUP)
            before = contents(db.path)
            with db.serve() as process:
                authentication(db)
                matrix(db)
                failures(db)
                assert contents(db.path)==before and not pool(db).exists()
                files(db)
                process.terminate()
                process.wait(timeout=5)
                confidential(process.stderr.read())
            with db.serve():
                assert db.cli(LOOK)['rows']==[[8]]
            print(profile, 'authentication, 3 roles x 10 SQL cases, inspect, failed tx and files OK')
