"""Schema protocol, limit boundaries, isolation and common SQL with PostgreSQL."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.fixtures.cluster import cluster
from tests.server.check_sql_alter import sql, inspect
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, run, send
from tests.recovery.sql_schema import SETUP, CHANGE, model, table, field, meta, descriptor, secondary
from tests.concurrency.check_sql_tree import u32, row
from tests.regression.check_reuse import audit
from tools.build.sql import ROOT


def metadata(db):
    db.init()
    with db.serve(), db.api(ADMIN) as a, db.api(ADMIN) as b:
        for s in SETUP:
            sql(a,s)
        old=db.state()
        sql(a,'begin')
        sql(b,'begin')
        for s in CHANGE:
            sql(a,s)
        before=inspect(b,table='stock')['metadata']
        after=inspect(a,table='stock')['metadata']
        assert before['layout']==1 and after['layout']==2
        assert before['indexes'][0]['id']==1
        assert [i['id'] for i in after['indexes']]==[2,3]
        assert after['columns'][2]['default']==1 and 'default' not in after['columns'][0]
        assert after['constraints'][2]['postfix']==[{'columnId':2},0,'>=']
        assert after['constraints'][3]['indexId']==3
        edge=dict(kind='reference',id=4,tableId=2,targetTableId=1,targetColumnId=1)
        assert edge in after['dependencies'] and edge in inspect(a,table='base')['metadata']['dependencies']
        assert inspect(a,include=['indexes'])['rows']==[[2,'lookup',2,2,False,None],[3,'single',2,2,True,6]]
        assert sql(a,'select * from stock where amount=3')['rows']==[[-1,3,1]]
        assert sql(b,'select * from stock where units=3')['rows']==[[8,3]]
        assert db.state()==old
        sql(b,'update stock set units=5 where pk=8')
        sql(a,'commit')
        assert inspect(b,table='stock')['metadata']==before
        sql(b,'commit','GENERATION_CONFLICT')
        sql(b,'rollback')
        assert inspect(b,table='stock')['metadata']==after
        other=inspect(b,table='stock',include=['indexes'])['metadata']
        assert other['indexes']==after['indexes'] and 'constraints' not in other
        assert db.cli(r'\d stock')['metadata']==after
        out=run(db.args,READ+b'\\di\n\\d stock\n\\q\n')
        assert b'lookup' in out.stdout and b'FOREIGN KEY' in out.stdout
        assert send(a,dict(v=4,id='u',op='inspect',table='stock',include=['views']))['error']['code']=='UNSUPPORTED'
        for key in [READ,WRITE]:
            with db.api(key) as f:
                for s in ['drop index unknown','create index i on missing(x)',
                          'drop table missing','alter table missing drop column c']:
                    sql(f,s,'PERMISSION_DENIED')
        for v in [1,2,3]:
            sql(a,'begin')
            sql(a,'drop index lookup')
            sql(a,'select 1','UNSUPPORTED',v)
            sql(a,'commit','TRANSACTION_ABORTED')
            sql(a,'rollback')
        with db.api(ADMIN) as f:
            sql(f,'begin')
            sql(f,'drop table stock')
            sql(f,'drop table base')
        assert db.cli(r'\d stock')['metadata']==after
        sql(a,'begin')
        sql(a,'alter table stock rename to inventory')
        sql(a,'alter table inventory add constraint bad check(amount<2)','CHECK_FAILED')
        sql(a,'commit','TRANSACTION_ABORTED')
        sql(a,'rollback')
        assert db.cli(r'\d stock')['metadata']==after
        audit(db.path/'data',model(True))
        sql(a,'alter table stock rename column amount to totals')
        sql(a,'update stock set totals=-1','CHECK_FAILED')
        sql(a,'alter table stock add constraint present check(totals is not null)','CHECK_FAILED')
        sql(a,'alter table stock alter column totals set default null')
        assert inspect(a,table='stock')['metadata']['columns'][1]['default'] is None
    with db.serve():
        assert db.cli('select pk from stock where totals=3')['rows']==[[-1]]


def boundaries(db):
    db.init()
    with db.serve(), db.api(ADMIN) as f:
        sql(f,'create table many(k integer primary key, n integer)')
        for lo in range(0,5454,500):
            sql(f,'insert into many values '+','.join(f'({i},1)' for i in range(lo,min(lo+500,5454))))
        base=inspect(f)['generation']
        # 4 group bytes, 65 + name length, 62 meta, 26 COPY, 24 per entry.
        n=131072-157-24*5454
        assert n==19
        sql(f,'create index '+'x'*(n+1)+' on many(n)','LIMIT_EXCEEDED')
        assert inspect(f)['generation']==base and inspect(f,include=['indexes'])['rows']==[]
        sql(f,'create index '+'x'*n+' on many(n)')
        assert len(sql(f,'select k from many where n=1')['rows'])==5454
        base=inspect(f)['generation']
        for statement in ['alter table many add column rate integer default 1',
                          'drop table many', 'update many set n=2']:
            sql(f,statement,'LIMIT_EXCEEDED')
        sql(f,'begin')
        sql(f,'create table scratch(k integer primary key)')
        sql(f,'drop table many','LIMIT_EXCEEDED')
        sql(f,'commit','TRANSACTION_ABORTED')
        sql(f,'rollback')
        assert inspect(f)['generation']==base
        assert inspect(f)['rows']==[[1,'many']]
        assert sql(f,'select n from many where k=5453')['rows']==[[1]]
        # Once the index grows past the transaction limit even its removal must fail atomically.
        sql(f,'insert into many values (5454,1),(5455,1),(5456,1),(5457,1)')
        base=inspect(f)['generation']
        sql(f,'drop index '+'x'*n,'LIMIT_EXCEEDED')
        assert inspect(f)['generation']==base
        assert sql(f,'select k from many where n=2')['rows']==[]
        assert len(sql(f,'select k from many where n=1')['rows'])==5458
    with db.serve():
        assert db.cli('select k from many where n=1')['indexId']==1


def index_bytes(db):
    db.init()
    values={k:None if k%7==0 else k%19-9 for k in range(-180,181)}
    values[-2**31]=-2**31
    values[2**31-1]=2**31-1
    with db.serve(), db.api(ADMIN) as f:
        sql(f,'create table sample (v integer, k integer primary key)')
        sql(f,'insert into sample values '+','.join(
            f'({v if v is not None else "null"},{k})' for k,v in values.items()))
        sql(f,'create index ix on sample(v)')
        for step in range(4):
            if step==1:
                sql(f,'update sample set v=v/2')
                values={k:None if v is None else int(v/2) for k,v in values.items()}
            if step==2:
                sql(f,'delete from sample where k=0')
                del values[0]
                sql(f,'update sample set v=null where k=-1')
                values[-1]=None
            if step==3:
                sql(f,'drop index ix')
            expected={b'\x10':meta(1,1,1,int(step!=3),1,0)}
            table(expected,1,b'sample',field(b'v',1),field(b'k',2,2,1))
            if step!=3:
                expected[b'\x13'+u32(1)]=descriptor(1,1,1,b'ix',idx=1)
            for k,v in values.items():
                expected[row(1,k)]=b'\1\1'+(b'\1' if v is None else b'\0'+u32(v+2**31))
                if step!=3:
                    expected[secondary(1,v,k)]=b''
            audit(db.path/'data',expected)
            for x in set(values.values())-{None}:
                r=sql(f,f'select k from sample where v={x}')
                assert ('indexId' in r)==(step!=3)
                assert sorted(r['rows'])==sorted([k] for k,v in values.items() if v==x)


def compare(db,pg):
    db.init()
    with db.serve(), db.api(ADMIN) as f:
        for statement in SETUP+CHANGE:
            sql(f,statement)
            pg.sql(statement)
        for statement in ['select * from stock','select pk from stock where amount=2',
                          'select * from stock where amount=3','select * from stock where amount=-3']:
            got=Counter(map(tuple,sql(f,statement)['rows']))
            expected=Counter(tuple(int(x) if x else None for x in line.split('|'))
                             for line in pg.sql(statement).splitlines())
            assert got==expected,(statement,got,expected)
        audit(db.path/'data',model(True))
        for statement in ['drop table stock','drop table base']:
            pg.sql(statement)
            sql(f,statement)


if __name__=='__main__':
    with cluster() as pg:
        for mode in ('debug','release'):
            for case in (metadata,compare,index_bytes,boundaries):
                with TemporaryDirectory() as tmp:
                    db=Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db')
                    if case==compare:
                        case(db,pg)
                    else:
                        case(db)
                    print(mode,case.__name__,'OK')
