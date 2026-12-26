"""Independent expected bytes, including dependency edges, row layouts and every secondary key."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import struct

from tests.concurrency.check_sql_tree import row, u32
from tests.regression.check_reuse import audit
from tests.server.sql_fixture import ADMIN, Database, run
from tests.server.check_sql_transactions import advanced

SETUP = [
    'create table base(k integer primary key)',
    'create table stock(pk integer primary key, units integer)',
    'create table retired(k integer primary key)',
    'insert into base values(1),(2)',
    'insert into stock values(-1,2),(0,null),(8,3)',
    'insert into retired values(5)',
    'create index old_idx on stock(units)',
]
CHANGE = [
    'drop index old_idx',
    'drop table retired',
    'alter table stock add column pid integer default 1',
    'alter table stock rename column units to amount',
    'create index lookup on stock(amount)',
    'alter table stock add constraint link foreign key(pid) references base(k)',
    'alter table stock add constraint avail check(amount>=0)',
    'alter table stock add constraint single unique(amount)',
    'delete from stock where pk=8',
    'update stock set amount=amount+1 where pk=-1',
    'insert into stock values(10,2,2),(11,null,null)',
]


def meta(max_id, live, max_idx, indexes, max_constraint, constraints):
    return struct.pack('>B6I',2,max_id,live,max_idx,indexes,max_constraint,constraints)


def text(x):
    return bytes([len(x)])+x


def field(name, ordinal, flag=0, constraint=0, default=2**32+1):
    return u32(ordinal)+u32(constraint)+default.to_bytes(5,'big')+bytes([flag])+text(name)


def table(expected, identifier, name, *fields, layout=1, maximum=None):
    expected[b'\x11'+name]=u32(identifier)
    expected[b'\x12'+u32(identifier)]=(b'\2'+u32(layout)+u32(maximum or len(fields))+text(name)
                                     + bytes([len(fields)])+b''.join(fields))


def descriptor(kind, owner, column, name, idx=0, target=0, ref=0, op=0, code=()):
    return struct.pack('>BB5IB',1,kind,owner,column,idx,target,ref,op)+text(name)+b''.join(
        x.to_bytes(8,'big') for x in code)


def secondary(i, value, pk):
    return b'\x30'+u32(i)+bytes([value is None])+u32(0 if value is None else value+2**31)+u32(pk+2**31)


def model(new):
    expected={b'\x10':meta(3,2,3,2,6,3) if new else meta(3,3,1,1,3,0)}
    table(expected,1,b'base',field(b'k',1,2,1))
    for k in [1,2]:
        expected[row(1,k)]=b'\1\1\0'
    pk=field(b'pk',1,2,2)
    if not new:
        table(expected,2,b'stock',pk,field(b'units',2))
        table(expected,3,b'retired',field(b'k',1,2,3))
        expected[row(3,5)]=b'\1\1\0'
        expected[b'\x13'+u32(1)]=descriptor(1,2,2,b'old_idx',idx=1)
        data=[(-1,2),(0,None),(8,3)]
    else:
        table(expected,2,b'stock',pk,field(b'amount',2),field(b'pid',3,default=2**31+1),layout=2)
        expected[b'\x13'+u32(2)]=descriptor(1,2,2,b'lookup',idx=2)
        expected[b'\x14'+u32(4)]=descriptor(4,2,3,b'link',target=1,ref=1)
        expected[b'\x14'+u32(5)]=descriptor(3,2,0,b'avail',op=6,code=[2,2,44,0,2**31,44])
        expected[b'\x14'+u32(6)]=descriptor(2,2,2,b'single',idx=3)
        data=[(-1,3,1),(0,None,1),(10,2,2),(11,None,None)]
    for k,*values in data:
        nulls=sum(2**(i+1) for i,x in enumerate(values) if x is None)
        expected[row(2,k)]=(b'\2'+u32(2) if new else b'\1\1')+bytes([nulls])+b''.join(
            u32(x+2**31) for x in values if x is not None)
        for idx in ([2,3] if new else [1]):
            expected[secondary(idx,values[0],k)]=b''
    return expected


def stopped(exe, point):
    with TemporaryDirectory() as tmp:
        db=Database(exe,Path(tmp)/'db')
        db.init()
        script=Path(tmp)/'ddl.sql'
        script.write_text(';\n'.join(SETUP))
        args=[*db.args,'--json','--single-transaction','-f',script]
        with db.serve():
            run(args,ADMIN)
            old=db.state()
            audit(db.path/'data',model(False))
        script.write_text(';\n'.join(CHANGE))
        with db.serve(NX_BULK_KILL=point):
            code=1 if point=='tx-staged' else 2
            out=run(args,ADMIN,code)
            replies=[json.loads(line) for line in out.stdout.splitlines()]
            assert len(replies)==len(CHANGE)+2 and all(r['ok'] for r in replies[:-1]),replies
            assert replies[-1]['error']==dict(code='INTERNAL_ERROR' if code==1 else 'OUTCOME_UNKNOWN',
                                              retryable=False),replies[-1]
            assert replies[-1]['confirmedCommits']==0
        new=point not in ('tx-staged','wal-half')
        for _ in range(2):
            with db.serve():
                state=db.state()
                if new:
                    assert all(r['generation']==advanced(old[0]['generation']) for r in state)
                    assert state[0]['rows']==[[1,'base'],[2,'stock']]
                    assert state[-1]['rows']==[[-1,3,1],[0,None,1],[10,2,2],[11,None,None]]
                    assert db.cli('select pk from stock where amount=3')['rows']==[[-1]]
                    assert db.cli(r'\di')['rows']==[[2,'lookup',2,2,False,None],[3,'single',2,2,True,6]]
                    assert state[3]['metadata']['constraints'][1]['referencesTableId']==1
                else:
                    assert old==state
                assert all(not p.stat().st_size for p in (db.path/'data/wal.d').iterdir())
                audit(db.path/'data',model(new))


def invalid_ddl_reply(exe):
    """The CLI cannot publish a second statement after losing the first result."""
    from concurrent.futures import ThreadPoolExecutor
    import socket
    from tests.server.sql_fixture import receive
    from tests.recovery.sql_transactions import frame

    with TemporaryDirectory() as tmp, socket.socket(socket.AF_UNIX) as listener:
        db=Database(exe,tmp)
        listener.bind(str(db.endpoint))
        listener.listen()
        listener.settimeout(5)
        for stmt in ['alter table x rename to y','drop table x','create index i on x(n)','drop index i']:
            with ThreadPoolExecutor(1) as pool:
                stream=ADMIN+(stmt+';\ncreate table y(k integer primary key);\n').encode()
                task=pool.submit(run,[*db.args,'--json'],stream,2)
                with listener.accept()[0] as s:
                    s.settimeout(5)
                    assert s.recv(32,socket.MSG_WAITALL)==ADMIN
                    s.sendall(frame(dict(v=1,ok=True,maxVersion=4)))
                    with s.makefile('rwb') as f:
                        q=receive(f)
                        assert q['v']==4 and q['sql'].strip()==stmt+';'
                        s.sendall(frame(dict(v=4,id=q['id'],command='CREATE TABLE',ok=True,tx='idle',
                                             generation=dict(token='8',seq='1'),before=dict(token='8',seq='0'),
                                             outcome='committed')))
                        assert json.loads(task.result().stdout)['error']==dict(code='OUTCOME_UNKNOWN',
                                                                              retryable=False)
                        assert not f.read(1)


def disconnected(exe):
    from tests.server.check_sql_alter import sql
    from tests.server.sql_fixture import request, wait_for
    from tests.recovery.sql_transactions import frame
    with TemporaryDirectory() as tmp:
        db=Database(exe,tmp)
        db.init()
        with db.serve():
            for stmt in SETUP:
                db.cli(stmt,ADMIN)
        with db.serve(NX_SQL_BARRIER='1'):
            with db.api(ADMIN) as f:
                sql(f,'begin')
                for stmt in CHANGE:
                    sql(f,stmt)
                f.write(frame(request('commit',4)))
                f.flush()
                gate=wait_for(lambda:next(db.path.glob('.writer.*'),None))
            gate.unlink()
        with db.serve():
            audit(db.path/'data',model(False))
