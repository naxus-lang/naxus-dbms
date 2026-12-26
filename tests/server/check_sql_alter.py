"""Schema changes with old readers, stable IDs, and layout conversion."""
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.server.sql_fixture import Database, ADMIN, READ, WRITE, send, request
from tools.build.sql import ROOT


def sql(f, stmt, code=None, version=4):
    r=send(f,request(stmt,version))
    assert r['v']==version and r['ok']==(not code), (stmt,r)
    if code:
        assert r['error']['code']==code and r['error']['retryable'] is False and 'rows' not in r, (stmt,r)
    return r


def inspect(f, **options):
    r=send(f,dict(v=4,id='meta',op='inspect',**options))
    assert r['ok'],r
    return r


def alter(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a, db.api(READ) as b:
        sql(a,'create table unused(k integer primary key)')
        sql(a,'create table stock (a integer, k integer primary key, b integer default -4)')
        sql(a,'insert into stock values (null,1,default),(4,2,null)')
        sql(a,'alter table stock add column q integer not null','NOT_NULL')
        sql(a,'alter table stock alter column a set not null','NOT_NULL')
        sql(a,'alter table stock drop column k','UNSUPPORTED')
        sql(a,'alter table stock rename to unused','DUPLICATE_TABLE')
        sql(a,'alter table stock rename column a to k','DUPLICATE_COLUMN')
        sql(b,'alter table missing drop column k','PERMISSION_DENIED')
        sql(a,'drop table stock','UNSUPPORTED',3)
        old=sql(b,'begin')['generation']
        for end in ['rollback','commit']:
            sql(a,'begin')
            for statement in [
                'drop table unused','alter table stock rename to items',
                'alter table items rename column b to quantity',
                'alter table items add column sell integer not null default 9',
                'alter table items drop column a','alter table items add column a integer',
                'alter table items alter column sell set default 7',
                'insert into items values(3,default,default,default)',
                'update items set a=1','alter table items alter column a set not null',
                'alter table items alter column a drop not null',
                'alter table items alter column sell drop default',
            ]:
                assert sql(a,statement)['outcome']=='pending'
            assert inspect(a)['rows']==[[2,'items']]
            assert [r[1] for r in inspect(a,table='items')['rows']]==[2,3,4,5]
            assert sql(a,'select * from items')['rows']==[[1,-4,9,1],[2,None,9,1],[3,-4,7,1]]
            assert sql(b,'select * from stock')['rows']==[[None,1,-4],[4,2,None]]
            assert db.cli(r'\dt')['generation']==old
            sql(a,end)
            if end=='rollback':
                assert inspect(a)['generation']==old
            else:
                assert int(inspect(a)['generation']['seq'])==int(old['seq'])+1
            assert sql(b,'select * from stock')['rows']==[[None,1,-4],[4,2,None]]
        sql(b,'commit')
        sql(b,'select * from stock','UNKNOWN_TABLE')
    with db.serve():
        assert db.cli(r'\dt')['rows']==[[2,'items']]
        assert db.cli('select * from items')['rows']==[[1,-4,9,1],[2,None,9,1],[3,-4,7,1]]
        db.cli('drop table items',ADMIN)
        assert db.cli(r'\dt')['rows']==[]
        db.cli('create table items (k integer primary key)',ADMIN)
        assert db.cli(r'\dt')['rows']==[[3,'items']]
    with db.serve():
        assert db.cli('select * from items')['rows']==[]


if __name__=='__main__':
    for mode in ('debug','release'):
        with TemporaryDirectory() as tmp:
            alter(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db'))
            print(mode,'DDL, stable IDs, existing rows, defaults and visibility OK')
