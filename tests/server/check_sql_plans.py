"""Observe actual storage requests independently of the v5 planner and CLI."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import time

from tests.recovery.sql_transactions import frame
from tests.server.sql_fixture import request, wait_for
from pathlib import Path
from tempfile import TemporaryDirectory
import sys

from tests.concurrency.check_sql_tree import row
from tests.recovery.sql_schema import secondary
from tests.server.check_sql_queries import query, SETUP
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, Database
from tools.build.sql import build

FULL = lambda table: (row(table, -2**31), row(table, 2**31-1))
JOIN = 'select a.id,b.id,b.rate from units a left join costs b on a.zone=b.zone'
AGG = ('select a.zone,count(b.id),sum(b.rate) from units a left join costs b on a.zone=b.zone '
       'where a.zone in (select zone from costs where zone=2) group by a.zone having count(*)>1')
SINGLE = 'select rate from costs where zone=2'
PRIMARY = 'select a.id,b.id from units a join costs b on b.id=a.zone where a.id=-1'
CHANGES = [None, 'create index iz on costs(zone)', 'update costs set zone=4 where id=-1',
           'delete from costs where id=0', 'drop index iz', 'create index iz on costs(zone)']


def point(t, pk):
    return (row(t,pk),)*2


def ix(i, z):
    return secondary(i,z,-2**31), secondary(i,z,2**31-1)


def traced(f, stmt, log):
    log.write_text('')
    r = query(f,stmt)
    reads = [tuple(bytes.fromhex(k) for k in s.split()) for s in log.read_text().splitlines()]
    return r,reads


def bag(r):
    return Counter(map(tuple,r['rows']))


def compare(db, tmp):
    log = tmp/'ranges'
    db.init()
    right = {-1:2, 0:2, 1:4, 2:None, 3:5}
    zones = [4,2,None,2,2,4,7,9]
    with db.serve(), db.api(ADMIN) as f:
        for stmt in SETUP:
            query(f,stmt)
    for step,change in enumerate(CHANGES):
        with db.serve(NX_SQL_TRACE=str(log)), db.api(ADMIN) as f:
            if change:
                query(f,change)
            if step==2:
                right[-1]=4
            if step==3:
                del right[0]
            idx = [0,1,1,1,0,2][step]

            def matches(z):
                return [ix(idx,z)] + [point(2,k) for k,v in right.items() if v==z]

            lookup = matches(2) if idx else [FULL(2)]
            join = [FULL(1)]
            if idx:
                for z in zones:
                    if z is not None:
                        join.extend(matches(z))
            else:
                join.append(FULL(2))
            expected = {}
            state = db.state()
            for stmt,ranges in [(JOIN,join),(AGG,lookup+join),(SINGLE,lookup),
                                (PRIMARY,[point(1,-1),point(2,2)])]:
                before = contents(db.path)
                plan,observed = traced(f,'EXPLAIN '+stmt,log)
                assert not observed and 'rows' not in plan and 'indexId' not in plan
                assert contents(db.path)==before
                assert plan['generation']==state[0]['generation']
                blocks = plan['plan']['queries']
                root = blocks[0]
                if stmt==PRIMARY:
                    assert [s['node'] for s in root['sources']]==['PrimaryKeyLookup']*2
                    assert root['join']=='INNER'
                else:
                    last = root['sources'][-1]
                    assert last['tableId']==2
                    assert last['node']==('IndexLookup' if idx else 'TableScan')
                    assert last.get('indexId',0)==idx
                    if stmt!=SINGLE:
                        assert root['join']=='LEFT'
                        assert root['sources'][0]==dict(tableId=1,alias='a',node='TableScan')
                        if idx:
                            assert last['columnId']==1 and last['outerColumnId']==2
                if stmt==AGG:
                    assert root['filter'] and root['having'] and root['groupKeys']==1
                    assert blocks[1]['kind']=='IN' and blocks[1]['sources'][0].get('indexId',0)==idx
                r,actual = traced(f,stmt,log)
                assert ranges==actual, (step,stmt,actual,ranges)
                assert r['generation']==plan['generation']
                expected[stmt]=bag(r)
            query(f,'explain select 1/0 from units')
            assert db.state()==state
        # Test builds can disable all lookup paths. Use the exact same DB
        # and SQL after a restart, checking full ranges and the result bag.
        with db.serve(NX_SQL_TRACE=str(log), NX_SQL_FULL_SCAN='1'), db.api() as f:
            for stmt,rows in expected.items():
                r,ranges = traced(f,stmt,log)
                assert bag(r)==rows and 'indexId' not in r
                assert ranges==([FULL(2)] if stmt==SINGLE else
                                ([FULL(2)] if stmt==AGG else [])+[FULL(1),FULL(2)])
            assert db.state()==state


def interleave(db, tmp):
    gate=tmp/'read.gate'
    db.init()
    with db.serve(),db.api(ADMIN) as f:
        for stmt in SETUP:
            query(f,stmt)
        expected=query(f,AGG)
    with db.serve(NX_SQL_READ_GATE=str(gate)), db.api(ADMIN) as writer, db.api() as reader:
        with ThreadPoolExecutor(1) as threads:
            result=threads.submit(query,reader,AGG)
            wait_for(gate.exists)
            try:
                query(writer,'begin')
                query(writer,'alter table costs rename column rate to price')
                query(writer,'create index tmp_ix on costs(zone)')
                query(writer,'delete from costs')
                query(writer,'commit')
            finally:
                gate.unlink()
            assert result.result()==expected
    with db.serve():
        assert not db.cli(AGG.replace('b.rate','b.price'))['rows']
    with db.serve(NX_SQL_READ_GATE=str(gate),NX_SQL_SHORT_TX='1'),db.api(ADMIN) as f:
        query(f,'begin')
        query(f,'delete from units')
        with ThreadPoolExecutor(1) as threads:
            result=threads.submit(query,f,'select count(*) from units','TRANSACTION_TIMEOUT')
            wait_for(gate.exists)
            time.sleep(.65)
            gate.unlink()
            assert result.result()['tx']=='failed'
        query(f,'rollback')
    # The dropped reader must release the snapshot and discard private writes.
    with db.serve(NX_SQL_READ_GATE=str(gate)):
        with db.api(ADMIN) as f:
            query(f,'begin')
            query(f,'delete from units')
            f.write(frame(request('select count(*) from units',5)))
            f.flush()
            wait_for(gate.exists)
        gate.unlink()
    with db.serve():
        assert db.cli('select count(*) from units')['rows']==[['8']]


def overflow(db):
    db.init()
    for seed,expr in [('count','count(*)'),('max','sum(1)'),('min','sum(-1)'),('max','avg(1)')]:
        with db.serve(NX_SQL_AGG_SEED=seed),db.api() as f:
            query(f,'select '+expr,'NUMERIC_OUT_OF_RANGE')
            assert query(f,'select 1')['rows']==[[1]]


if __name__=='__main__':
    with TemporaryDirectory() as out:
        build(Path(sys.argv[1]),output=Path(out),faults=True)
        for mode in ('debug','release'):
            with TemporaryDirectory() as tmp:
                compare(Database(Path(out)/mode/'naxus-dbms',Path(tmp)/'db'),Path(tmp))
                exe=Path(out)/mode/'naxus-dbms'
                interleave(Database(exe,Path(tmp)/'mix'),Path(tmp))
                overflow(Database(exe,Path(tmp)/'overflow'))
                print(mode,'single snapshot, timeout, disconnect, overflow OK')
                print(mode,'six index states, 24 plans, observed ranges, forced scans, unchanged DB OK')
