"""Exercise pinned parent + append-only suffix using the SQL fault build."""
from collections import Counter
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import signal
import sys
from tempfile import TemporaryDirectory
from zlib import crc32

from tests.concurrency.check_sql_tree import row, u32
from tests.fixtures.cluster import cluster
from tests.recovery.sql_schema import SETUP, CHANGE, model, secondary
from tests.regression.check_reuse import audit
from tests.recovery.sql_transactions import frame
from tests.server.check_sql_queries import as_text, query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, Database, published, receive, request, send, wait_for
from tools.build.sql import ROOT, build


def number(b):
    return int.from_bytes(b, 'big')


def image(path, base=b''):
    """Decode every key, including definitions, IDs and index values, outside the engine."""
    h = (path/'tree.nxb').read_bytes()
    assert h[:3] == (b'NXB' if base else b'NXH') and h[3:4] in (b'2', b'3')
    assert crc32(h[:28]+h[32:]) == number(h[28:32])
    token = number(h[4:12])
    size = number(h[12:20])
    assert size ^ number(h[20:28]) == 2**64-1
    seq = number(h[84:92]) if h[3:4] == b'3' else 0
    data = base + (path/f'nodes.{token:016x}').read_bytes()
    assert len(data) == size
    assert all((path/'wal.d'/seg).stat().st_size == 0 for seg in ('a','b'))
    items = []

    def checked(pos, length):
        buf = data[pos:pos+length]
        assert len(buf) == length and crc32(buf[:-4]) == number(buf[-4:])
        return buf

    def visit(level, pos, length):
        node = checked(pos, length)
        assert node[:4] == b'NXP1' and number(node[4:8]) == level
        count, end = number(node[8:12]), number(node[12:16])
        assert 0 < count <= 128 and end+count*4+4 == length
        for j in range(end, end+count*4, 4):
            at = number(node[j:j+4]) + (0 if level else 2)
            width = number(node[at:at+4])
            at += 4
            key = node[at:at+width]
            at += width + (0 if level else 4)
            child, n = number(node[at:at+8]), number(node[at+8:at+12])
            if level:
                visit(level-1, child, n)
            else:
                items.append((key, checked(child, n+4)[:-4]))

    root = h[32:84]
    assert crc32(root[:-4]) == number(root[-4:])
    visit(number(root[8:12]), number(root[16:24]), number(root[12:16]))
    result = dict(items)
    assert len(result) == number(root[24:32]) and items == sorted(result.items())
    return token, seq, data, result


def attach(f, error=None):
    r = send(f, dict(op='test-branch', id='branch', v=5))
    if error:
        assert not r['ok'] and r['error']['code'] == error, r
    else:
        assert r['ok'], r
    return r


def released(pool):
    wait_for(lambda: not (pool/'branch').exists())
    fd = os.open(pool, os.O_RDONLY | os.O_DIRECTORY)
    try:
        def unlocked():
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return True
            except BlockingIOError:
                return False
        wait_for(unlocked)
    finally:
        os.close(fd)


@contextmanager
def branch(db, pool):
    with db.api(ADMIN) as f:
        r = attach(f)
        before = image(db.path/'data')
        token, seq, data, items = before
        assert (r['source'],r['seq'],r['limit']) == (token,seq,len(data))
        head = (db.path/'data/tree.nxb').read_bytes()
        assert r['nodeReads'] == 0 and r['metadataReads'] == len(head)
        assert r['token'] != token
        scratch = pool/'branch'
        assert (scratch/'tree.nxb').stat().st_size == 84
        assert image(scratch, data) == (r['token'], 0, data, items)
        yield f, r, before
    released(pool)


def setup(db, statements):
    db.init()
    with db.serve(), db.api(ADMIN) as f:
        for stmt in statements:
            query(f, stmt)


def compare(exe, root, pool, pg):
    db = Database(exe,root/'source')
    normal = Database(exe,root/'normal')
    for d in (db,normal):
        setup(d, SETUP)
        audit(d.path/'data', model(False))
    for s in SETUP:
        pg.sql(s)
    before = contents(db.path)
    with db.serve(NX_SQL_BRANCH_TEST=str(pool)), normal.serve(), normal.api(ADMIN) as ref:
        with branch(db,pool) as (f,r,old):
            with db.api(ADMIN) as other:
                attach(other,'BUSY')
            query(f,'begin')
            query(f,'delete from stock')
            query(f,'rollback')
            query(f,'begin')
            query(f,'insert into stock values(-1,7)','DUPLICATE_KEY')
            query(f,'select * from stock','TRANSACTION_ABORTED')
            query(f,'rollback')
            assert image(pool/'branch',old[2])[1:] == (0,old[2],model(False))
            for stmt in ['begin',*CHANGE,'commit']:
                a,b = query(f,stmt),query(ref,stmt)
                for k in ('affected','tx','command','outcome'):
                    assert a.get(k) == b.get(k)
            pg.sql(';'.join(CHANGE))
            assert image(pool/'branch',old[2])[1::2] == (1,model(True))
            for stmt in ['alter table stock add column extra integer default 7',
                         'alter table stock drop column extra',
                         'delete from stock where pk=-1',
                         'insert into stock values(-1,3,1)']:
                query(f,stmt)
                query(ref,stmt)
                pg.sql(stmt)
            for stmt in ['select * from stock', 'select pid from stock',
                         'select amount from stock where amount=2',
                         'select b.k,s.amount from base b left join stock s on b.k=s.pid']:
                expected = pg.sql(f"COPY ({stmt}) TO STDOUT WITH (FORMAT CSV, NULL 'NULL')")
                rows = query(f,stmt)['rows']
                assert Counter(map(tuple,rows)) == Counter(map(tuple,query(ref,stmt)['rows']))
                assert Counter(tuple(map(as_text,x)) for x in rows) == Counter(
                    tuple(line.split(',')) for line in expected.splitlines())
                assert query(f,'explain '+stmt)['plan'] == query(ref,'explain '+stmt)['plan']
            current = image(pool/'branch',old[2])
            assert current[1] == 5 and current[3] == image(normal.path/'data')[3]
            assert contents(db.path) == before
        with db.api(READ) as f:
            attach(f,'DENIED')
    assert contents(db.path) == before
    for name in ('stock','base'):
        pg.sql('drop table '+name)
    print(exe.parent.name, 'DDL, IDs, constraints, all rows/indexes, rollback, SQL/PG bags and plans OK')


def after_commit(exe, root, pool):
    db=Database(exe,root/'after-commit')
    setup(db,['create table counts(id integer primary key,v integer)',
              'insert into counts values (1,0)'])
    with db.serve(NX_SQL_BRANCH_TEST=str(pool)), db.api(ADMIN) as writer:
        for i in range(1,3):
            update=query(writer,'update counts set v=v+1 where id=1 returning v')
            assert update['outcome']=='committed' and update['rows']==[[i]]
        # No explicit wait or source recovery. Only the owner may drain a
        # live WAL. The new branch must see the last acknowledged version.
        with branch(db,pool) as (f,r,old):
            assert r['seq']==int(update['generation']['seq'])
            before=contents(db.path)
            assert query(f,'select v from counts where id=1')['rows']==[[2]]
            query(f,'update counts set v=3 where id=1')
            assert query(f,'select v from counts where id=1')['rows']==[[3]]
            assert image(db.path/'data')==old and contents(db.path)==before
        assert query(writer,'select v from counts where id=1')['rows']==[[2]]


def large(exe, root, pool):
    db = Database(exe,root/'large')
    setup(db,['create table bins(id integer primary key, qty integer)',
              'create index ix on bins(qty)'])
    with db.serve(NX_SQL_BRANCH_TEST=str(pool)), db.api(ADMIN) as writer:
        for count in (0,512,8192):
            for start in range(0 if count==512 else 512,count,512):
                query(writer,'insert into bins values '+','.join(
                    f'({i},{i})' for i in range(start,start+512)))
            if count:
                query(writer,'update bins set qty=-1 where id=0')
                edited=query(writer,'update bins set qty=0 where id=0')
                published(db,edited['generation'])
            before = contents(db.path)
            with branch(db,pool) as (f,r,old):
                suffix = next((pool/"branch").glob("nodes.*"))
                print(exe.parent.name, 'rows, source bytes, metadata read, nodes read, suffix at fork:',
                      count, len(old[2]), r['metadataReads'], r['nodeReads'], suffix.stat().st_size)
                if count < 8192:
                    assert contents(db.path) == before
                    continue
                def expected(pk, qty):
                    result = old[3].copy()
                    result[row(1,pk)] = b'\1\1\0'+u32(qty+2**31)
                    del result[secondary(1,pk,pk)]
                    result[secondary(1,qty,pk)] = b''
                    return result
                query(f,'update bins set qty=-7 where id=1')
                branch_state = image(pool/'branch',old[2])
                assert branch_state[3] == expected(1,-7)
                delta = len(branch_state[2])-len(old[2])
                assert 0 < delta < len(old[2])//4
                assert contents(db.path) == before
                # The parent now appends at the same logical position as the child.
                edited=query(writer,'update bins set qty=-9 where id=8191')
                published(db,edited['generation'])
                parent = image(db.path/'data')
                assert parent[0:2] == (old[0],old[1]+1)
                assert parent[2].startswith(old[2]) and len(parent[2]) > len(old[2])
                assert parent[3] == expected(8191,-9)
                assert query(f,'select id from bins where qty=8191')['rows'] == [[8191]]
                assert query(f,'select id from bins where qty=-7')['rows'] == [[1]]
                assert query(f,'select sum(qty) from bins')['rows'] == [[str(sum(range(count))-8)]]
                assert query(writer,'select id from bins where qty=1')['rows'] == [[1]]
                assert image(pool/'branch',old[2]) == branch_state
                print(exe.parent.name, 'point update suffix, concurrent source growth:',
                      delta, len(parent[2])-len(old[2]))
            assert image(db.path/'data') == parent
            audit(db.path/'data',parent[3])
            edited=query(writer,'update bins set qty=8191 where id=8191')
            published(db,edited['generation'])
            assert image(db.path/'data')[3] == old[3]
    print(exe.parent.name,'independent scans and concurrent parent/child updates OK')



def wal_mode(f, path, stmt, kind, token):
    # Pause the actual checkpoint thread after logging. Inspect the real
    # record while publication is in flight, independently of SQL outcomes.
    f.write(frame(request(stmt,5)))
    f.flush()

    def record():
        for name in ('a','b'):
            buf = (path/'wal.d'/name).read_bytes()
            if len(buf) >= 48 and len(buf) == 48+number(buf[32:36]):
                return buf

    buf = wait_for(record)
    assert buf[:4] == (b'NWR5' if path.name=='branch' else b'NWS6') and number(buf[4:8]) == kind and number(buf[8:16]) == token
    assert number(buf[24:32]) == number(buf[16:24])+1
    assert crc32(buf[:44]) == number(buf[44:48]) and crc32(buf[48:]) == number(buf[36:40])
    r = receive(f)
    assert r['ok'] and r['outcome'] == 'committed', r


def lifetime(exe, root, pool):
    db = Database(exe,root/'lifetime')
    db.init()
    with db.serve(NX_SQL_BRANCH_TEST=str(pool),NX_BULK_STALL_MS='350'), db.api(ADMIN) as other:
        create = 'create table loc(k integer primary key)'
        with branch(db,pool) as (f,r,old):
            assert old[1] == 0 and len(old[3]) == 1
            wal_mode(f,pool/'branch',create,11,r['token'])
            wal_mode(other,db.path/'data',create,11,old[0])
            wal_mode(f,pool/'branch','insert into loc values (3)',11,r['token'])
            assert query(other,'select * from loc')['rows'] == []
        wal_mode(other,db.path/'data','insert into loc values (4)',10,old[0])
        assert query(other,'select * from loc')['rows'] == [[4]]
    print(exe.parent.name,'empty parent, append-only pin and return to reusable allocation OK')


def failures(exe, root, pool):
    db = Database(exe,root/'faults')
    setup(db,['create table parts(id integer primary key, qty integer)',
              'insert into parts values(1,7),(2,null)'])
    data = db.path/'data'
    nodes = next(data.glob('nodes.*'))
    before = contents(db.path)
    env = dict(NX_SQL_BRANCH_TEST=str(pool))
    edit = 'update parts set qty=8 where id=1'
    # A branch must never repair the two logs, truncate a tail or ignore a busy publisher.
    with db.serve(**env):
        for file in (data/'wal.d/a',data/'wal.d/b',nodes):
            size = file.stat().st_size
            try:
                with file.open('ab') as out:
                    out.write(b'unpublished')
                dirty = contents(db.path)
                with db.api(ADMIN) as f:
                    attach(f,'RECOVERY_REQUIRED')
                released(pool)
                assert contents(db.path) == dirty
            finally:
                os.truncate(file,size)
        fd = os.open(data,os.O_RDONLY)
        try:
            fcntl.flock(fd,fcntl.LOCK_EX)
            with db.api(ADMIN) as f:
                attach(f,'BUSY')
        finally:
            os.close(fd)
        released(pool)
    assert contents(db.path) == before
    with db.serve(**env,NX_BRANCH_SMALL='1'):
        with branch(db,pool) as (f,_,old):
            query(f,edit,'LIMIT_EXCEEDED')
            assert image(pool/'branch',old[2])[1] == 0
    with db.serve(**env,NX_BRANCH_GROWTH='1'):
        with branch(db,pool) as (f,_,_):
            db.cli(edit.replace('=8','=9'), ADMIN)
            query(f,edit,'CANCELLED')
    # Use the new parent generation for the remaining tests.
    before = contents(db.path)
    with db.serve(**env,NX_BRANCH_SHORT='1'):
        with branch(db,pool) as (f,_,_):
            query(f,'begin')
            query(f,edit)
            assert f.read(1) == b''
    with db.serve(**env):
        with branch(db,pool) as (f,_,_):
            query(f,'begin')
            query(f,edit)
            # Disconnect with uncommitted work.
        with branch(db,pool) as (f,r,_):
            query(f,edit)
            os.kill(r['worker'],signal.SIGKILL)
            assert f.read(1) == b''
    for stop in ('tx-staged','wal-sync','renamed'):
        with db.serve(**env,NX_BULK_KILL=stop):
            with branch(db,pool) as (f,_,_):
                error = 'INTERNAL_ERROR' if stop=='tx-staged' else 'OUTCOME_UNKNOWN'
                query(f,edit,error)
        assert contents(db.path) == before
    # An interrupted owner leaves only a disposable suffix. Closing the
    # helper must not make a later request execute on the source.
    with db.serve(**env), db.api(ADMIN) as f:
        r = attach(f)
        query(f,edit)
        os.kill(r['guard'],signal.SIGKILL)
        def unpinned():
            with nodes.open('rb') as original:
                try:
                    fcntl.flock(original,fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return True
                except BlockingIOError:
                    return False
        wait_for(unpinned)
        query(f,'select * from parts','CANCELLED')
    assert (pool/'branch/lease').is_file()
    with db.serve(**env):
        released(pool)
        assert db.cli('select qty from parts where id=1')['rows'] == [[9]]
    assert contents(db.path) == before
    # Never sweep unknown workspaces or follow a link.
    work = pool/'branch'
    work.mkdir(mode=0o700)
    (work/'tree.nxb').write_bytes(b'not ours')
    with db.serve(**env),db.api(ADMIN) as f:
        attach(f,'STORAGE_ERROR')
    assert (work/'tree.nxb').read_bytes() == b'not ours'
    (work/'tree.nxb').unlink()
    work.rmdir()
    work.symlink_to(data,target_is_directory=True)
    with db.serve(**env),db.api(ADMIN) as f:
        attach(f,'STORAGE_ERROR')
    work.unlink()
    assert contents(db.path) == before
    print(exe.parent.name,'WAL, tail, contention, size, growth, deadline, disconnect, kills, restart OK')



def compatibility(current, old):
    """Both v5 clients plus in-place reopen in both directions, no private op."""
    with TemporaryDirectory(dir='/tmp') as t:
        root = Path(t)
        pool = root/'pool'
        pool.mkdir(mode=0o700)
        for i,(server,client) in enumerate(((current,old),(old,current))):
            db = Database(server,root/str(i))
            db.init()
            cli = Database(client,db.path)
            with db.serve(NX_SQL_BRANCH_TEST=str(pool)),db.api(ADMIN) as f:
                attach(f,'UNSUPPORTED')
                assert not list(pool.iterdir())
                cli.cli('create table bins(id integer primary key,qty integer)',ADMIN)
                cli.cli('insert into bins values(1,8),(2,null)',ADMIN)
                cli.cli('create index lookup on bins(qty)',ADMIN)
                assert cli.cli('select sum(qty) from bins')['rows'] == [['8']]
            initial = contents(db.path)
            with cli.serve():
                assert db.cli('select id from bins where qty=8')['indexId'] == 1
            assert initial == contents(db.path)
    print(current.parent.name,'v5 both directions, file reopen, no test entry OK')


def check(exe):
    with TemporaryDirectory(dir='/tmp') as t:
        root = Path(t)
        pool = root/'pool'
        pool.mkdir(mode=0o700)
        with cluster() as pg:
            compare(exe, root, pool, pg)
        after_commit(exe, root, pool)
        large(exe, root, pool)
        lifetime(exe,root,pool)
        failures(exe, root, pool)


if __name__ == '__main__':
    with TemporaryDirectory() as output:
        build(Path(sys.argv[1]),output=Path(output),faults=True)
        for mode in ('debug','release'):
            check(Path(output)/mode/'naxus-dbms')
            if len(sys.argv)>2:
                compatibility(ROOT/'out'/mode/'naxus-dbms',Path(sys.argv[2]).resolve())
