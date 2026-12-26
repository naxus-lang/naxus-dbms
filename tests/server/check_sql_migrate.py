"""Run with the original M29.9.3 executable as the first argument."""
from pathlib import Path
import json
import os
import sys
from tempfile import TemporaryDirectory

from tests.server.sql_fixture import Database, ADMIN, WRITE, run
from tests.server.check_sql_tables import contents
from tools.build.sql import ROOT, build


def migrate(exe, old, tmp):
    source = Database(old, tmp/'source')
    target = Database(exe, tmp/'target')
    args = [exe, 'migrate', '-d', source.path, '--to', target.path]
    source.init()
    with source.serve():
        source.cli('CREATE TABLE stock (qty INTEGER, id INTEGER PRIMARY KEY)', ADMIN, version=3)
        source.cli('INSERT INTO stock VALUES (NULL,1),(-4,2)', WRITE, version=3)
        run(args, code=1)
    legacy = Database(exe,source.path)
    with legacy.serve():
        legacy.cli('UPDATE stock SET qty=9 WHERE id=2',WRITE,version=3)
        legacy.cli('DROP TABLE stock',ADMIN,1,3)
    # New CLI against an actual M29.9.3 server.
    with source.serve():
        assert legacy.cli('select * from stock', version=3)['rows']==[[None,1],[9,2]]
        legacy.cli('alter table stock drop column qty',ADMIN,1,3)
    original = contents(source.path)
    run(args[:-1]+[source.path/'nested'],code=1)
    run(args)
    run(args,code=1)
    assert original==contents(source.path)
    assert (target.path/'SQL_FORMAT').read_bytes()[:8]==b'NXSQL002'
    assert original[Path('SQL_FORMAT')][8:]!=(target.path/'SQL_FORMAT').read_bytes()[8:]
    run([old,'serve','-d',target.path],ADMIN,1)
    with target.serve():
        assert target.cli('select * from stock')['rows']==[[None,1],[9,2]]
        assert target.cli(r'\dt')['generation']['seq']=='0'
        target.cli('alter table stock add column score integer default 7',ADMIN)
        target.cli('create index ix on stock(score)',ADMIN)
        # M29.9.3 client cannot execute v4 DDL, but its DML still maintains the index.
        client=Database(old,target.path)
        client.cli('drop table stock',ADMIN,1,3)
        client.cli('update stock set score=9 where id=2',WRITE,version=3)
        assert target.cli('select id from stock where score=9')['rows']==[[2]]
        generation=target.cli(r'\dt')['generation']
        # A migrated table must update the new index atomically across restarts.
        script=tmp/'edit.sql'
        script.write_text('update stock set score=11 where id=2;insert into stock values(3,1,11)')
        command=[*target.args,'--json','--single-transaction','-f',script]
        failed=json.loads(run(command,WRITE,1).stdout.splitlines()[-1])
        assert failed['error']['code']=='DUPLICATE_KEY' and failed['confirmedCommits']==0
    with target.serve():
        assert target.cli(r'\dt')['generation']==generation
        assert target.cli('select id from stock where score=9')['rows']==[[2]]
        assert not target.cli('select id from stock where score=11')['rows']
        script.write_text('update stock set score=11 where id=2;insert into stock values(3,3,11)')
        commit=json.loads(run(command,WRITE).stdout.splitlines()[-1])
        assert commit['confirmedCommits']==1 and commit['before']==generation
        assert commit['generation']==generation | dict(seq=str(int(generation['seq'])+1))
    with target.serve():
        rows=target.cli('select id from stock where score=11')
        assert rows['indexId']==1 and sorted(rows['rows'])==[[2],[3]]
        assert rows['generation']==commit['generation']
        assert not target.cli('select id from stock where score=9')['rows']
        target.cli('delete from stock',WRITE)
    assert contents(source.path)==original
    with source.serve():
        assert source.cli('select * from stock',version=3)['rows']==[[None,1],[9,2]]


def interrupted(exe, old, tmp):
    # The original files may still contain an admitted transaction.
    source = Database(old,tmp/'old')
    source.init()
    with source.serve():
        source.cli('create table t (n integer primary key)',ADMIN,version=3)
    legacy = Database(exe,source.path)
    with legacy.serve(NX_BULK_KILL='wal-sync'):
        assert legacy.cli('insert into t values (42)',WRITE,2,3)['error']['code']=='OUTCOME_UNKNOWN'
    original = contents(source.path)
    assert any(p.stat().st_size for p in (source.path/'data/wal.d').iterdir())
    args=[exe,'migrate','-d',source.path,'--to']
    for point in ['init-data','init-marker']:
        target=Database(exe,tmp/point)
        run([*args,target.path],code=99,env={**os.environ,'NX_BULK_KILL':point})
        assert not (target.path/'SQL_FORMAT').exists()
        run([*target.args,'serve'],ADMIN,1)
        assert contents(source.path)==original
    target=Database(exe,tmp/'new')
    run([*args,target.path])
    with target.serve():
        assert target.cli('select * from t')['rows']==[[42]]
    assert original==contents(source.path)


if __name__=='__main__':
    for mode in ('debug','release'):
        with TemporaryDirectory() as tmp:
            migrate(ROOT/'out'/mode/'naxus-dbms',Path(sys.argv[1]).resolve(),Path(tmp))
            print(mode, 'cold migration, source unchanged, format boundaries OK')
    if len(sys.argv)>2:
        with TemporaryDirectory() as root:
            build(Path(sys.argv[2]),output=Path(root),faults=True)
            for mode in ('debug','release'):
                with TemporaryDirectory() as tmp:
                    interrupted(Path(root)/mode/'naxus-dbms',Path(sys.argv[1]).resolve(),Path(tmp))
                    print(mode,'cold WAL recovery on copy, interrupted migration OK')
