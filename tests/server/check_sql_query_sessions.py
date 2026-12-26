"""v5 transaction visibility, authority, CLI modes and prior releases."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

from tests.recovery.sql_transactions import frame
from tests.server.check_sql_plans import JOIN, AGG, SINGLE, bag
from tests.server.check_sql_queries import query, SETUP
from tests.server.check_sql_tables import contents
from tests.server.check_sql_transactions import advanced
from tests.server.sql_fixture import ADMIN, WRITE, READ, Database, receive, request, run, send
from tools.build.sql import ROOT

EDIT = ['alter table costs add column value integer default 42',
        'alter table costs rename column rate to price', 'create index iz on costs(zone)',
        'update costs set zone=2,price=-5 where id=1', 'delete from costs where id=0',
        'insert into costs values (2,9,7,default)']
NEW = AGG.replace('b.rate','b.price')


def tx(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a, db.api(ADMIN) as b:
        for stmt in SETUP:
            query(a,stmt)
        old = query(b,'begin')['generation']
        old_rows = query(b,AGG)
        assert old_rows['rows']==[[2,'6','42']]
        for end in ('rollback','commit'):
            assert query(a,'begin')['generation']==old
            for stmt in EDIT:
                assert query(a,stmt)['outcome']=='pending'
            inspect = dict(v=5,id='meta',op='inspect',table='costs')
            before = (query(a,NEW),send(a,inspect),query(a,'select * from costs'))
            assert before[0]['rows']==[[2,'9','27']]
            assert before[1]['metadata']['indexes'][0]['id']==1
            raw=contents(db.path)
            plan = query(a,'explain '+NEW)
            assert plan['generation']==old and plan['tx']=='active'
            assert plan['plan']['queries'][0]['sources'][1]['indexId']==1
            assert contents(db.path)==raw
            assert before==(query(a,NEW),send(a,inspect),query(a,'select * from costs'))
            assert query(b,AGG)==old_rows
            assert db.cli(AGG)['rows']==old_rows['rows']
            result=query(a,end)
            if end=='rollback':
                assert query(a,AGG)['generation']==old
                assert not send(a,inspect)['metadata']['indexes']
            else:
                assert result['generation']==advanced(old)
        assert query(b,AGG)==old_rows
        assert query(b,'explain '+AGG)['plan']['queries'][0]['sources'][1]['node']=='TableScan'
        query(b,'update units set zone=7 where id=1')
        assert query(b,'commit','GENERATION_CONFLICT')['tx']=='failed'
        query(b,'rollback')
        assert query(b,NEW)['rows']==[[2,'9','27']]
        for v in (1,2,3,4):
            query(a,'begin')
            query(a,'drop index iz')
            assert send(a,request('select 1',v))['error']['code']=='UNSUPPORTED'
            query(a,'commit','TRANSACTION_ABORTED')
            query(a,'rollback')
        query(a,'begin')
        query(a,'drop index iz')
        query(a,'select id from units a join costs c on a.id=c.id','AMBIGUOUS_COLUMN')
        query(a,'explain '+NEW,'TRANSACTION_ABORTED')
        query(a,'rollback')
        # Pending DDL, DML and their plan disappear on disconnect.
        query(a,'begin')
        query(a,'drop index iz')
        query(a,'delete from costs')
        assert not query(a,NEW)['rows']
        assert query(a,'explain '+NEW)['plan']['queries'][0]['sources'][1]['node']=='TableScan'
    with db.serve():
        assert db.cli(NEW)['rows']==[[2,'9','27']]
        assert db.cli('explain '+NEW)['plan']==plan['plan']
        assert db.cli('select * from costs where zone=2')['indexId']==1


def roles(db, tmp):
    db.init()
    with db.serve():
        for stmt in SETUP:
            db.cli(stmt,ADMIN)
        script=tmp/'query.sql'
        script.write_text(AGG+';\nEXPLAIN '+JOIN+';')
        for role in (READ, WRITE, ADMIN):
            with db.api(role) as f:
                for stmt in (AGG, 'EXPLAIN '+JOIN):
                    assert db.cli(stmt,role)==query(f,stmt)
                query(f,'begin')
                query(f,'explain '+JOIN)
                assert query(f,'commit')['outcome']=='unchanged'
                for stmt in ['explain update costs set rate=1','explain analyze select * from costs',
                             'explain drop table costs','explain select 1; delete from costs']:
                    code='SYNTAX_ERROR' if ';' in stmt else 'UNSUPPORTED'
                    query(f,stmt,code)
                    assert db.cli(stmt,role,1)['error']['code']==code
                for stmt,need in [('delete from costs where id=99',WRITE),('drop table missing',ADMIN)]:
                    error = 'PERMISSION_DENIED' if role==READ or (need==ADMIN and role!=ADMIN) else (
                        'UNKNOWN_TABLE' if need==ADMIN else None)
                    assert query(f,stmt,error)==db.cli(stmt,role,1 if error else 0)
            output=run([*db.args,'--json','--single-transaction','-f',script],role).stdout
            begin,rows,plan,end=map(json.loads,output.splitlines())
            assert rows['rows']==[[2,'6','42']] and plan['plan']['queries'][0]['join']=='LEFT'
            assert end['confirmedCommits']==0 and begin['generation']==end['generation']
            console=run(db.args, role+script.read_bytes()+b'\n\\q\n')
            assert b'2 | 6 | 42' in console.stdout and b'TableScan' in console.stdout
        assert db.cli(AGG)['rows']==[[2,'6','42']]


def compatibility(new, old, tmp):
    for n,(server,client) in enumerate([(new,old),(old,new)]):
        db=Database(server,tmp/str(n))
        db.init()
        cli=Database(client,db.path)
        with db.serve():
            for stmt in SETUP+['create index iz on costs(zone)']:
                cli.cli(stmt,ADMIN,version=4)
            assert cli.cli(SINGLE,version=4)['indexId']==1
            cli.cli('update costs set rate=5 where id=-1',WRITE,version=4)
            for stmt in (JOIN, 'explain '+SINGLE, 'select sum(rate) from costs'):
                assert cli.cli(stmt,READ,1,4)['error']['code']=='UNSUPPORTED'
            out=run([*cli.args,'--json'],WRITE+b'begin;delete from costs;rollback;\n')
            assert [json.loads(s)['tx'] for s in out.stdout.splitlines()]==['active','active','idle']
            assert bag(cli.cli(SINGLE,version=4))==bag(dict(rows=[[7],[5]]))


def invalid(exe,tmp):
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(tmp/'sql.sock'))
        server.listen()
        server.settimeout(5)
        ok=dict(v=5,id='1',ok=True,tx='idle')
        for stmt,body,exit_code in [
            ('explain select 1',dict(command='EXPLAIN',plan=dict(queries=[])),1),
            ('select count(*)',dict(columns=[dict(name='count',type='BIGINT')],rows=[[1]]),1),
            ('select count(*)',dict(columns=[dict(name='count',type='BIGINT')],rows=[['9223372036854775808']]),1),
            ('delete from costs',dict(command='DELETE',plan={},affected=1),2),
            ('update costs set rate=1',None,2),
        ]:
            with ThreadPoolExecutor(1) as threads:
                args=[exe,'-d',tmp,'--json']
                client=threads.submit(run,args,ADMIN+(stmt+';\ndelete from units;\n').encode(),exit_code)
                with server.accept()[0] as s:
                    s.settimeout(5)
                    assert s.recv(32,socket.MSG_WAITALL)==ADMIN
                    s.sendall(frame(dict(v=1,ok=True,maxVersion=5)))
                    with s.makefile('rwb') as f:
                        assert receive(f)['sql']==stmt+';'
                        if body:
                            s.sendall(frame(ok|body))
                        else:
                            s.shutdown(socket.SHUT_WR)
                        error=json.loads(client.result().stdout)['error']
                        assert error['code']==('OUTCOME_UNKNOWN' if exit_code==2 else 'TRANSPORT_ERROR')
                        if exit_code==2:
                            assert not error['retryable']
                        assert not f.read(1), 'duplicate or subsequent command'


if __name__=='__main__':
    for mode in ('debug','release'):
        exe=ROOT/'out'/mode/'naxus-dbms'
        with TemporaryDirectory() as tmp:
            tmp=Path(tmp)
            tx(Database(exe,tmp/'tx'))
            roles(Database(exe,tmp/'roles'),tmp)
            invalid(exe,tmp)
            if len(sys.argv)>1:
                compatibility(exe,Path(sys.argv[1]).resolve(),tmp)
            print(mode,'DDL/DML, snapshots, rollback, conflict, disconnect, restart, roles, CLI, bad replies OK',
                  'v4 both ways OK' if len(sys.argv)>1 else '')
