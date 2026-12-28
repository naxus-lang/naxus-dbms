"""Bounded SQL checkpoints, live readers and interrupted server writes."""
import os
import signal
from pathlib import Path
from zlib import crc32

from tests.concurrency.check_sql_branch import attach, image, released
from tests.embedded_sql.storage_fixture import Database, private_db, server_group
from tests.recovery.sql_transactions import frame
from tests.regression.check_reuse import audit
from tests.server.check_sql_queries import query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, published, receive, request, run, wait_for


SETUP = ['create table items(k integer primary key,v integer)',
         'create index by_v on items(v)', 'insert into items values(1,0)']
EDIT = 'update items set v=v+1 where k=1 returning v'
LOOK = 'select v from items where k=1'


def latest(faults):
    for kill in (False, True):
        with private_db(faults) as db:
            db.init()
            server_group(db,SETUP)
            path=db.path/'data'
            gate=db.path.parent.resolve()/'before-rename'
            pool=gate.parent/'pool'
            pool.mkdir(mode=0o700)
            with db.serve(NX_SQL_PEAK=str(gate),NX_SQL_PEAK_SEQ='3',NX_SQL_BRANCH_TEST=str(pool)), \
                    db.api(ADMIN) as a, db.api() as b, db.api(ADMIN) as old:
                assert query(a,EDIT)['rows']==[[1]]
                assert query(b,LOOK)['rows']==[[1]]
                query(old,'begin')
                held=query(old,LOOK)
                first=(path/'tree.nxb').read_bytes()
                committed=query(a,EDIT)
                assert committed['outcome']=='committed' and committed['rows']==[[2]]
                wait_for(gate.exists)
                try:
                    assert (path/'tree.nxb').read_bytes()==first
                    assert query(old,LOOK)==held and held['rows']==[[1]]
                    for sql,rows in [(LOOK,[[2]]),('select k from items where v=2',[[1]]),
                                     ('select k from items where v=1',[])]:
                        response=query(b,sql)
                        assert response['generation']==committed['generation'] and response['rows']==rows
                    # A private branch cannot recover a pending generation
                    # even after its owner dies with the volatile slot set.
                    before=contents(path)
                    with db.api(ADMIN) as sandbox:
                        attach(sandbox,'BUSY')
                    released(pool)
                    assert contents(path)==before
                    if kill:
                        os.kill(int(gate.read_text().split()[0]),signal.SIGKILL)
                        with db.api(ADMIN) as sandbox:
                            attach(sandbox,'RECOVERY_REQUIRED')
                        released(pool)
                        assert contents(path)==before
                finally:
                    gate.unlink()
                query(old,'rollback')
            with db.serve(),db.api() as f:
                assert query(f,LOOK)['rows']==[[2]]
            assert image(path)[1]==3


def records(path, count):
    wal, = [f for f in (path/'wal.d').iterdir() if f.stat().st_size]
    data=wal.read_bytes()
    pos=0
    for i in range(count):
        h=data[pos:pos+48]
        assert h[:4]==b'NWS6' and crc32(h[:44])==int.from_bytes(h[44:48],'big')
        assert int.from_bytes(h[16:24],'big')==2+i and int.from_bytes(h[24:32],'big')==3+i
        n=int.from_bytes(h[32:36],'big')
        assert crc32(data[pos+48:pos+48+n])==int.from_bytes(h[36:40],'big')
        pos+=48+n
    assert pos==len(data)
    return wal


def interrupted(faults, server, app):
    for pinned in (False, True):
        for point in ('sql-deferred','sql-batch-synced','torn'):
            with private_db(faults) as db:
                db.init()
                server_group(db,SETUP)
                path=db.path/'data'
                n=1 if point=='sql-deferred' else 10
                stop='sql-batch-synced' if point=='torn' else point
                with db.serve(NX_BULK_KILL=stop,NX_SQL_IDLE_MS='500'),db.api(ADMIN) as writer,db.api() as reader:
                    if pinned:
                        query(reader,'begin')
                        assert query(reader,LOOK)['rows']==[[0]]
                    assert query(writer,EDIT)['rows']==[[1]]
                    before=contents(path)
                    writer.write(frame(request(EDIT,5))*n)
                    writer.flush()
                    for i in range(n-1):
                        r=receive(writer)
                        assert r['outcome']=='committed' and r['rows']==[[2+i]]
                    lost=receive(writer)
                    assert lost['error']=={'code':'OUTCOME_UNKNOWN','retryable':False}
                    if pinned:
                        assert query(reader,LOOK)['rows']==[[0]]
                        query(reader,'rollback')
                wal=records(path,n)
                after=contents(path)
                assert {k for k,v in before.items() if after[k]!=v}=={wal.relative_to(path)}
                # A foreign WAL or corrupt complete record cannot be consumed.
                app.run(db.path,code=6)
                assert contents(path)==after
                target=n+1
                other=Database(server,db.path)
                if point=='torn':
                    good=wal.read_bytes()
                    wal.write_bytes(good[:-1]+bytes([good[-1]^1]))
                    damaged=contents(path)
                    run([*other.args,'serve'],READ,1)
                    assert contents(path)==damaged
                    # Simulate a short final append. The lost request is
                    # never retried, and every earlier receipt must survive.
                    wal.write_bytes(good[:-1])
                    target-=1
                if point=='sql-batch-synced':
                    # Interrupt replay both before and after the single rename.
                    stage='renamed' if pinned else 'wal-data'
                    run([*db.args,'serve'],READ,1,env={**os.environ,'NX_BULK_KILL':stage})
                    records(path,n)
                for _ in range(2):
                    with other.serve(),other.api() as client:
                        result=query(client,LOOK)
                        assert result['rows']==[[target]] and int(result['generation']['seq'])==1+target
                _,seq,_,items=image(path)
                assert seq==1+target
                audit(path,items)
                assert app.ok(db.path,[f'select k from items where v={target}'])[0]['rows']==[[1]]
    print(faults.parent.name,'server WAL recovery, corruption and torn tail, 6 stops OK',flush=True)


def unpublished(faults):
    with private_db(faults) as db:
        db.init()
        server_group(db,SETUP)
        with db.serve(NX_SQL_IDLE_MS='1000',NX_BULK_KILL='sql-slot-unpublished'), \
                db.api(ADMIN) as writer,db.api() as reader:
            assert query(writer,EDIT)['rows']==[[1]]
            prior=query(writer,EDIT)
            assert prior['rows']==[[2]] and query(reader,LOOK)['rows']==[[2]]
            writer.write(frame(request(EDIT,5)))
            writer.flush()
            assert receive(writer)['error']=={'code':'OUTCOME_UNKNOWN','retryable':False}
            records(db.path/'data',2)
            live=query(reader,LOOK)
            assert live['rows']==[[3]]
            assert int(live['generation']['seq'])==int(prior['generation']['seq'])+1
            assert query(reader,'select k from items where v=3')['rows']==[[1]]
        with db.serve(),db.api() as reader:
            assert query(reader,LOOK)['rows']==[[3]]


def bounded(faults,app):
    unpublished(faults)
    with private_db(faults) as db:
        db.init()
        server_group(db,SETUP)
        path=db.path/'data'
        with db.serve(NX_SQL_IDLE_MS='1000'),db.api(ADMIN) as writer,db.api() as reader:
            assert query(writer,EDIT)['rows']==[[1]]
            before=contents(path)
            for i in range(127):
                r=query(writer,EDIT)
                assert r['outcome']=='committed' and r['rows']==[[2+i]]
                if i in (1,2,16,63,125):
                    live=query(reader,LOOK)
                    assert live['generation']==r['generation'] and live['rows']==r['rows']
                    assert query(reader,f'select k from items where v={2+i}')['rows']==[[1]]
                    assert query(reader,f'select k from items where v={1+i}')['rows']==[]
            records(path,127)
            assert (path/'tree.nxb').read_bytes()==before[Path('tree.nxb')]
            current=query(reader,LOOK)
            assert current['rows']==[[128]] and current['generation']==r['generation']
            cut=query(writer,EDIT)
            assert cut['rows']==[[129]]
            published(db,cut['generation'])
            assert image(path)[1]==130
            assert query(writer,EDIT)['rows']==[[130]]
        # Normal disconnect must drain the last, shorter batch.
        assert image(path)[1]==131
        assert app.ok(db.path,[EDIT])[0]['rows']==[[131]]
        with db.serve():
            assert db.cli(LOOK)['rows']==[[131]]
    print(faults.parent.name,'128 WAL commits per checkpoint, reader, EOF and clean switches OK',flush=True)
