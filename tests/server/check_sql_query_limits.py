"""Real row, group, JSON envelope, depth and working storage boundaries."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.server.check_sql_queries import query
from tests.server.sql_fixture import ADMIN, Database
from tools.build.sql import ROOT


def size(obj):
    return len(json.dumps(obj,separators=(',',':')).encode())


def limits(db):
    db.init()
    with db.serve(),db.api(ADMIN) as f:
        query(f,'create table mass(k integer primary key)')
        query(f,'create table vacant(id integer primary key)')
        for i in range(0,65536,900):
            query(f,'insert into mass values '+','.join(f'({x})' for x in range(i,min(i+900,65536))))
        assert query(f,'select count(*) from mass')['rows']==[['65536']]
        join='select count(*) from mass m left join vacant v on v.id+1=m.k'
        member='select 2 in (select k from mass)'
        assert query(f,join)['rows']==[['65536']]
        assert query(f,member)['rows']==[[True]]
        group='select k from mass where k<{} group by k having count(*)>1'
        assert query(f,group.format(16384))['rows']==[]
        query(f,group.format(16385),'LIMIT_EXCEEDED')
        # Each aggregate needs a count/state pair per group. Keep the input
        # and result cardinality fixed while exceeding the byte budget.
        def wide(n):
            return 'select '+','.join(['sum(k)']*n)+' from mass where k<16000 group by k having count(*)>1'
        assert query(f,wide(32))['rows']==[]
        query(f,wide(64),'LIMIT_EXCEEDED')
        assert query(f,'select '+'('*64+'1'+')'*64)['rows']==[[1]]
        query(f,'select '+'('*65+'1'+')'*65,'LIMIT_EXCEEDED')
        assert query(f,'select 1'.ljust(8192))['rows']==[[1]]
        query(f,'select 1'.ljust(8193),'LIMIT_EXCEEDED')
        shape='select 1 as {} from mass where k<{}'
        base=size(query(f,shape.format('a',1)))
        more,pad=divmod(65536-base,4)
        good=query(f,shape.format('a'*(1+pad),1+more))
        assert size(good)==65536
        query(f,shape.format('a'*(2+pad),1+more),'LIMIT_EXCEEDED')
        old=good['generation']
        query(f,'begin')
        query(f,'insert into mass values(65536)')
        error=query(f,member,'LIMIT_EXCEEDED')
        assert error['tx']=='failed'
        query(f,'commit','TRANSACTION_ABORTED')
        query(f,'rollback')
        assert query(f,'select count(*) from mass')['generation']==old
        query(f,'insert into mass values(65536)')
        query(f,join,'LIMIT_EXCEEDED')
        query(f,member,'LIMIT_EXCEEDED')
        # Reading input for an aggregate has no materialized-row limit.
        assert query(f,'select count(*),sum(k) from mass')['rows']==[['65537',str(sum(range(65537)))]]
        assert query(f,'select k from mass where k=65536')['rows']==[[65536]]
    with db.serve():
        assert db.cli('select count(*) from mass')['rows']==[['65537']]


if __name__=='__main__':
    for mode in ('debug','release'):
        with TemporaryDirectory() as tmp:
            limits(Database(ROOT/'out'/mode/'naxus-dbms',Path(tmp)/'db'))
            print(mode,'65536/65537 rows and JSON bytes, 16384/16385 groups, depth, memory, rollback OK')
