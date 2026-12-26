"""Compare v6 details to independent trees, normal SQL, EXPLAIN and PostgreSQL."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image, setup
from tests.fixtures.cluster import cluster
from tests.recovery.sql_schema import SETUP, CHANGE, model
from tests.recovery.sql_transactions import frame
from tests.server.check_sql_preview import check, direct, pool, request
from tests.server.check_sql_queries import query, as_text
from tests.server.check_sql_plans import FULL, ix, point
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, WRITE, READ, Database, run, receive, wait_for
from tools.build.sql import ROOT, build

INIT=['create table bins(id integer primary key,qty integer)',
      'insert into bins values(-1,7),(0,7),(1,null),(2,null)']
EDIT='update bins set qty=8 where id=-1'
INDEX='create index qty_ix on bins(qty)'
ADD='alter table bins add column available integer default 1'
WORK=[ADD,EDIT,INDEX,'update bins set available=1 where id=2']
PROBES=['select qty from bins',
        'select id from bins where qty=7',
        'select id from bins where qty=99',
        'select qty is null from bins',
        'select count(*),sum(qty),avg(qty) from bins',
        'select qty,count(*) from bins group by qty',
        'select x.id,y.id from bins x left join bins y on x.qty=y.qty',
        'select qty from bins where id in (select id from bins where qty=7)']


def both(db,text,queries=(),key=ADMIN,single=False,error=None):
    opts=dict(diff=True,details=True,singleTransaction=single)
    if queries:
        opts['compare']=queries
    r=direct(db,text,key,error,**opts)
    script=db.path.parent/'trial.sql'
    script.write_text(text)
    args=[*db.args,'--sandbox','--diff','-f',script,'--json']
    if single:
        args.append('--single-transaction')
    for q in queries:
        args+=['--compare',q]
    p=run(args,key,int(error is not None))
    other=check(json.loads(p.stdout),error)
    for name in ('diff','details','comparisons','confirmedCommits','completedStatements',
                 'sourceGeneration','currentGeneration','error'):
        assert r.get(name)==other.get(name), (name,str(r)[:400],p.stdout[:400])
    if error:
        for obj in r,other:
            assert not {'details','comparisons','results','diff'}.intersection(obj)
    else:
        assert len(r.get('comparisons',[]))==len(queries)
    assert not pool(db).exists()
    return r


def pg_bag(pg,sql):
    text=pg.sql(f"COPY ({sql}) TO STDOUT WITH (FORMAT CSV, NULL 'NULL')")
    return Counter(tuple(line.split(',')) for line in text.splitlines())


def normal(ref,pg):
    results=[]
    with ref.api(ADMIN) as f:
        for sql in PROBES:
            actual=query(f,sql)
            plan=query(f,'EXPLAIN '+sql)['plan']
            rows=actual['rows']
            assert Counter(tuple(map(as_text,row)) for row in rows)==pg_bag(pg,sql)
            results.append((Counter(map(tuple,rows)),
                            dict(rowCount=len(rows),columns=actual['columns'],plan=plan)))
    return results


def verify_bag(c,before,after):
    a,b=before[0],after[0]
    assert c['status']=='compared' and c['before']==before[1] and c['after']==after[1]
    assert c['planChanged']==(before[1]['plan']!=after[1]['plan'])
    assert c['rowsChanged']==(a!=b)
    assert c['removedRows']==sum((a-b).values()) and c['addedRows']==sum((b-a).values())
    changes=c['changes']
    assert changes['omitted']==0
    expected={row:(a[row],b[row]) for row in (a|b) if a[row]!=b[row]}
    assert len(expected)==changes['count']==len(changes['items'])
    assert expected=={tuple(x['row']):(x['before'],x['after']) for x in changes['items']}


def standard(db,pg):
    ref=Database(db.exe,db.path.parent/'control')
    setup(ref,INIT)
    pg.sql(';'.join(INIT))
    with ref.serve():
        old=normal(ref,pg)
        with ref.api(ADMIN) as f:
            for sql in WORK:
                query(f,sql)
        pg.sql(';'.join(WORK))
        new=normal(ref,pg)
    for single in False,True:
        r=both(db,';'.join(WORK),PROBES,single=single)
        assert r['confirmedCommits']==(1 if single else len(WORK))
        assert len(r['results'])==len(WORK)+2*single
        for i,c in enumerate(r['comparisons']):
            assert c['comparison']==i+1
            verify_bag(c,old[i],new[i])
        assert [(c['rowsChanged'],c['planChanged']) for c in r['comparisons'][:3]]==[
            (True,False),(True,True),(False,True)]
        assert r['comparisons'][0]['planChanges']==[]
        assert r['comparisons'][1]['planChanges']==[
            dict(queryId=0,source=0,field='node',before='TableScan',after='IndexLookup'),
            dict(queryId=0,source=0,field='columnId',after=2),
            dict(queryId=0,source=0,field='indexId',after=1)]
        assert any(x.get('source')==1 and x['field']=='node' for x in r['comparisons'][6]['planChanges'])
        assert any(x['queryId']==1 and x['field']=='node' for x in r['comparisons'][7]['planChanges'])
        d=r['details']
        assert d['changedCells']==5 and d['rows']['count']==4
        assert [s['kind'] for s in d['schema']['items']]==['column','index']
        for row in d['rows']['items']:
            assert row['tableId']==1 and row['change']=='updated'
            pk=row['primaryKey']
            cells={x['columnId']:x for x in row['columns']}
            assert set(cells)==({2,3} if pk==-1 else {3})
            if pk==-1:
                assert cells[2]==dict(columnId=2,before=7,after=8,beforeName='qty',
                                      afterName='qty',source='update',statement=2)
            assert cells[3]==dict(columnId=3,afterName='available',after=1,
                                  source='update' if pk==2 else 'backfill',statement=4 if pk==2 else 1)
    # Preserve NULL as a value even when its multiplicity alone changes.
    r=both(db,'update bins set qty=null where id=0',PROBES[:1],WRITE)
    assert {tuple(v['row']):(v['before'],v['after']) for v in
            r['comparisons'][0]['changes']['items']}=={(None,):(2,3),(7,):(2,1)}
    assert r['details']['rows']['items'][0]['columns'][0]['after'] is None
    print('8 SQL bags vs ordinary SQL and PostgreSQL, before/after plans, NULL and explicit updates OK')


def identifiers(db):
    r=both(db,'alter table bins rename column qty to value',['select * from bins'])
    c=r['comparisons'][0]
    assert c['columnsChanged'] and not c['rowsChanged'] and not c['planChanged']
    assert r['details']['changedCells']==0
    r=both(db,'alter table bins rename column qty to price;update bins set price=9 where id=1',
           ['select * from bins','select qty from bins','select price from bins',
            'select 1 from bins where id=42'])
    first,old,new,empty=r['comparisons']
    assert first['status']=='compared' and first['columnsChanged'] and first['rowsChanged']
    assert first['changes']['count']==2 and first['planChanged'] is False
    for c,missing in [(old,'after'),(new,'before')]:
        assert c['status']=='unavailable' and c[missing]['error']['code']=='UNKNOWN_COLUMN'
        assert 'changes' not in c and 'rowsChanged' not in c and 'planChanged' not in c
    assert empty['status']=='compared' and not empty['rowsChanged'] and empty['before']['rowCount']==0
    change=r['details']['schema']['items'][0]
    assert change['kind']=='column' and change['before']['id']==change['after']['id']==2
    assert r['details']['rows']['items'][0]['columns']==[dict(before=None,beforeName='qty',
        after=9,afterName='price',source='update',columnId=2,statement=2)]
    r=both(db,'alter table bins drop column qty;alter table bins add column qty integer default null',
           ['select * from bins','select qty from bins'])
    d=r['details']
    assert d['changedCells']==8
    assert [x['id'] for x in d['schema']['items']]==[2,3]
    for row in d['rows']['items']:
        x,y=row['columns']
        assert x['columnId']==2 and 'after' not in x and x['source']=='dropColumn'
        assert y['columnId']==3 and 'before' not in y and y['after'] is None and y['source']=='backfill'
    r=both(db,ADD+';alter table bins drop column available')
    assert r['details']['changedCells']==r['details']['schema']['count']==0
    assert r['diff']['rows']['updated']==4 and not r['details']['rows']['count']
    r=both(db,'alter table bins rename to boxes;'+INIT[0]+';'+INIT[1],
           ['select * from bins','select * from boxes'])
    assert r['comparisons'][0]['planChanged'] and not r['comparisons'][0]['rowsChanged']
    assert r['comparisons'][1]['before']['error']['code']=='UNKNOWN_TABLE'
    tables=[x for x in r['details']['schema']['items'] if x['kind']=='table']
    assert tables==[dict(kind='table',id=1,tableId=1,before='bins',after='boxes'),
                    dict(kind='table',id=2,tableId=2,after='bins')]
    r=both(db,'drop table bins;'+INIT[0]+';'+INIT[1],PROBES[:1],single=True)
    assert r['details']['rows']['count']==8 and r['comparisons'][0]['planChanged']
    assert {x['tableId'] for x in r['details']['rows']['items']}=={1,2}
    r=both(db,ADD+' not null')
    assert any(x['kind']=='constraint' and x['after']['kind']=='NOT NULL'
               for x in r['details']['schema']['items'])
    r=both(db,ADD,['select * from bins'])['comparisons'][0]
    assert r['status']=='incompatible' and r['columnsChanged'] and 'rowsChanged' not in r
    assert not r['planChanged'] and 'changes' not in r
    r=both(db,'alter table bins alter column qty set default 5;'
              'insert into bins values(5,default),(6,5);delete from bins where id=0')
    rows=r['details']['rows']['items']
    assert [x['columns'][1]['source'] for x in rows]==['delete','default','insert']
    assert all('after' not in x for x in rows[0]['columns'])
    assert r['details']['schema']['items'][0]['after']['default']==5
    r=both(db,'begin;'+ADD+';'+EDIT+';rollback;'+EDIT+';update bins set qty=7 where id=-1',
           PROBES[:1])
    assert not r['details']['rows']['count'] and not r['comparisons'][0]['rowsChanged']
    r=both(db,'begin;'+EDIT+';rollback;update bins set qty=12 where id=0')
    assert r['details']['rows']['items'][0]['columns'][0]['statement']==4
    print('rename, same-name recreation, defaults vs null, omitted values, rollback, zero vs unavailable OK')


def mixed_layout(exe,root):
    db=Database(exe,root/'layouts')
    setup(db,['create table rates(x integer,code integer primary key,y integer)',
              'insert into rates values(8,-2147483648,null),(7,2147483647,2)'])
    original=contents(db.path)
    with db.serve():
        text=('alter table rates drop column x;alter table rates add column extra integer;'
              'alter table rates rename column y to n;'
              'update rates set n=3 where code=2147483647;'
              'delete from rates where code=-2147483648')
        for single in False,True:
            r=both(db,text,['select * from rates'],single=single)
            removed,updated=r['details']['rows']['items']
            assert [removed['primaryKey'],updated['primaryKey']]==[-2147483648,2147483647]
            assert [c['source'] for c in removed['columns']]==['dropColumn','delete','delete']
            assert [c['source'] for c in updated['columns']]==['dropColumn','update','implicitNull']
            assert [c['columnId'] for c in updated['columns']]==[1,3,4]
            assert updated['columns'][2]['after'] is None
            assert updated['columns'][1]['before']==2 and updated['columns'][1]['after']==3
            assert r['comparisons'][0]['columnsChanged']
    assert contents(db.path)==original
    print('non-leading primary key, signed extremes and multiple rewrites OK')


def constraints(exe,root):
    db=Database(exe,root/'objects')
    setup(db,SETUP)
    before=contents(db.path)
    with db.serve():
        r=both(db,';'.join(CHANGE),['select * from retired','select * from stock'],single=True)
        assert r['comparisons'][0]['after']['error']['code']=='UNKNOWN_TABLE'
        assert r['comparisons'][1]['status']=='incompatible'
        d=r['details']
        assert d['changedCells']==12 and d['schema']['count']==11
        rules={x['after']['name']:x['after'] for x in d['schema']['items']
               if x['kind']=='constraint' and 'after' in x}
        assert rules['link']['referencesTableId']==1 and rules['link']['referencesColumnId']==1
        assert rules['link']['dependencies'][0]['targetTableId']==1
        assert rules['avail']['postfix']==[dict(columnId=2),0,'>=']
        assert rules['single']['indexId']==3
        indexes=[x for x in d['schema']['items'] if x['kind']=='index']
        assert sorted(x['id'] for x in indexes)==[1,2,3]
        assert image(db.path/'data')[3]==model(False)
    assert contents(db.path)==before
    print('typed DDL, dependencies, check program, unique index, FK and stable IDs OK')


def limits(db):
    for key in READ,WRITE,ADMIN:
        r=both(db,'select 1',['/* ; */ select 7; -- ok'],key)
        assert not r['comparisons'][0]['rowsChanged']
        if key==READ:
            both(db,EDIT,PROBES[:1],key,error='PERMISSION_DENIED')
        if key!=ADMIN:
            both(db,INDEX,PROBES[:1],key,error='PERMISSION_DENIED')
    r=both(db,'begin;'+EDIT,PROBES[:1],single=True,error='EXPLICIT_TRANSACTION')
    assert 'comparison' not in r['error'] and r['error']['statement']==1
    for q in ['delete from bins','select 1;delete from bins','commit',r'\dt',
              'explain select 1','-- nothing','select 1;\n/* ; */select 2']:
        r=both(db,EDIT,[q],error='INVALID_INPUT')
        assert r['completedStatements']==0 and r['confirmedCommits']==0
    for opt in [dict(compare=[]),dict(compare=[None]),dict(compare=[1]),dict(details='true')]:
        direct(db,EDIT,error='INVALID_INPUT',diff=True,**opt)
    direct(db,EDIT,error='INVALID_INPUT',compare=['select 1'])
    direct(db,EDIT,error='INVALID_INPUT',details=True)
    for bad in [['select 1']*17,['select 1'.ljust(8193)],['select 1'.ljust(8192)]*4]:
        direct(db,EDIT,error='LIMIT_EXCEEDED',diff=True,compare=bad)
    r=both(db,EDIT,['select 1']*16)
    assert len(r['comparisons'])==16
    r=both(db,EDIT,['select 1','select 1 + ;'],error='SYNTAX_ERROR')
    assert r['error']['comparison']==2 and r['error']['phase']=='before'
    r=both(db,EDIT+';insert into bins values(1,2)',PROBES[:1],error='DUPLICATE_KEY')
    assert r['confirmedCommits']==1 and r['error']['statement']==2
    r=both(db,';'*8200+EDIT,['select qty from bins where id=0'])
    assert not r['comparisons'][0]['rowsChanged']
    r=both(db,'update bins set qty=0 where id=0',['select 1/qty from bins'])
    assert r['comparisons'][0]['after']['error']['code']=='DIVISION_BY_ZERO'
    file=db.path.parent/'plain.sql'
    file.write_text(EDIT+';'+INDEX)
    p=run([*db.args,'--sandbox','--diff','-f',file,'--compare',PROBES[1]],ADMIN)
    assert b'column #2' in p.stdout and b'7 -> "qty" 8' in p.stdout
    assert b'plan changed' in p.stdout and b'added 0  removed 1' in p.stdout
    # More examples than fit, but complete counts using row multiplicities.
    text='insert into bins values '+','.join(f'({x},{x})' for x in range(10,810))
    r=both(db,text,['select qty from bins','select id from bins'])
    d=r['details']
    assert d['changedCells']==1600 and d['rows']['count']==800 and d['rows']['omitted']>0
    assert d['rows']['omitted']+len(d['rows']['items'])==800
    for c in r['comparisons']:
        assert c['changes']['count']==800 and c['changes']['omitted']>0
        assert c['addedRows']==800 and not c['removedRows']
    # Overflow of an actual SELECT is not a truncated diff or a valid empty bag.
    r=both(db,text,['select '+','.join(['qty']*35)+' from bins'],error='LIMIT_EXCEEDED')
    assert r['error']['phase']=='after' and r['confirmedCommits']==1
    print('limits, three roles, multi-frame, syntax, failures, exact totals and sample omission OK')


def execution_ranges(exe,root):
    db=Database(exe,root/'trace')
    setup(db,INIT)
    before=contents(db.path)
    log=root/'reads'
    with db.serve(NX_SQL_TRACE=str(log)):
        r=direct(db,INDEX,diff=True,details=True,compare=[PROBES[1]])
        c=r['comparisons'][0]
        assert c['planChanged'] and not c['rowsChanged']
        assert c['before']['plan']['queries'][0]['sources'][0]['node']=='TableScan'
        assert c['after']['plan']['queries'][0]['sources'][0]['node']=='IndexLookup'
        ranges=[tuple(bytes.fromhex(x) for x in line.split()) for line in log.read_text().splitlines()]
        assert ranges[0]==FULL(1)
        assert ranges[-3:]==[ix(1,7),point(1,-1),point(1,0)],ranges
    assert contents(db.path)==before
    print('observed scan before change and index range plus two primary lookups after change OK')


def concurrency(exe,root):
    db=Database(exe,root/'race')
    setup(db,INIT)
    other=Database(exe,root/'writer')
    write='update bins set qty=9 where id=-1'
    setup(other,INIT+[write])
    old=image(db.path/'data')
    gate=root/'paused'
    with db.serve(NX_PREVIEW_GATE=str(gate)),db.api(ADMIN) as f:
        f.write(frame(request(EDIT+';'+INDEX,diff=True,details=True,compare=PROBES[:2])))
        f.flush()
        wait_for(gate.exists)
        db.cli(write,WRITE)
        gate.unlink()
        r=receive(f)
        assert r['sourceGeneration']['seq']==str(old[1])
        assert r['currentGeneration']['seq']==str(old[1]+1)
        assert r['details']['rows']['items'][0]['columns'][0]['after']==8
        assert r['comparisons'][0]['changes']['items']==[
            dict(row=[7],before=2,after=1),dict(row=[8],before=0,after=1)]
        assert r['comparisons'][1]['planChanged']
    now=image(db.path/'data')
    assert now[:2]==(old[0],old[1]+1) and now[3]==image(other.path/'data')[3]
    before=contents(db.path)
    with db.serve(NX_PREVIEW_FEW_ORIGINS='1'):
        both(db,EDIT+';'+EDIT,PROBES[:1],single=True,error='LIMIT_EXCEEDED')
    with db.serve(NX_BULK_KILL='wal-sync'):
        r=direct(db,EDIT,error='OUTCOME_UNKNOWN',diff=True,details=True,compare=PROBES[:1])
        assert not {'comparisons','details'}.intersection(r)
    with db.serve(NX_PREVIEW_GATE=str(gate)):
        with db.api(ADMIN) as f:
            f.write(frame(request(EDIT,diff=True,details=True,compare=PROBES[:2])))
            f.flush()
            wait_for(gate.exists)
        gate.unlink()
        wait_for(lambda: not pool(db).exists())
    with db.serve():
        assert db.cli('select qty from bins where id=-1')['rows']==[[9]]
    assert contents(db.path)==before
    print('fixed generation while source changes, origin limit, unknown, disconnect and restart OK')


def compatibility(exe,old,root):
    path=root/'old'
    db=Database(exe,path)
    setup(db,INIT)
    before=contents(path)
    script=root/'change.sql'
    script.write_text(EDIT)
    for server,client in [(old,exe),(exe,old)]:
        with Database(server,path).serve():
            args=[client,'-d',path,'--sandbox','--diff','-f',script,'--json']
            r=json.loads(run(args,WRITE).stdout)
            assert r['diff']['rows']['updated']==1 and 'details' not in r
            if server==old:
                p=run([*args,'--compare',PROBES[0]],WRITE,1)
                assert json.loads(p.stdout)['error']['code']=='UNSUPPORTED'
    assert contents(path)==before
    print('M29.9.6.2 CLI and server, old summary, no comparison downgrade OK')


def invalid_reply(db,r):
    target=db.path.parent/'fake'
    target.mkdir(mode=0o700)
    script=target/'change.sql'
    script.write_text(EDIT)
    args=[db.exe,'-d',target,'--sandbox','--diff','-f',script,'--json','--compare',PROBES[0]]
    with socket.socket(socket.AF_UNIX) as server,ThreadPoolExecutor(1) as tasks:
        server.bind(str(target/'sql.sock'))
        server.listen()
        server.settimeout(5)
        for field in ('plan','delta','count','cell','missing'):
            bad=json.loads(json.dumps(r))
            c=bad['comparisons'][0]
            if field=='plan':
                c['planChanged']=True
            if field=='delta':
                c['planChanges']=[dict(queryId=0,source=0,field='node',after='IndexLookup')]
            if field=='count':
                c['changes']['items'][0]['before']=9999
            if field=='cell':
                del bad['details']['rows']['items'][0]['columns'][0]['before']
            if field=='missing':
                del bad['comparisons']
            client=tasks.submit(run,args,WRITE,2)
            with server.accept()[0] as s:
                s.settimeout(5)
                assert s.recv(32,socket.MSG_WAITALL)==WRITE
                s.sendall(frame(dict(v=1,ok=True,maxVersion=5,previewVersion=6,previewDetails=True)))
                with s.makefile('rwb') as f:
                    assert receive(f)==request(EDIT,diff=True,details=True,compare=PROBES[:1],singleTransaction=False)
                    s.sendall(frame(bad))
                    assert json.loads(client.result().stdout)['error']['code']=='OUTCOME_UNKNOWN'
                    assert not f.read(1)
    print('malformed plans, counts, cells and missing comparisons rejected without retry OK')


if __name__=='__main__':
    with TemporaryDirectory() as dest:
        build(Path(sys.argv[1]),output=Path(dest),faults=True)
        for mode in 'debug','release':
            print(mode)
            exe=ROOT/'out'/mode/'naxus-dbms'
            with TemporaryDirectory(dir='/tmp') as tmp:
                root=Path(tmp)
                db=Database(exe,root/'source')
                setup(db,INIT)
                original=contents(db.path)
                with db.serve(),cluster() as pg:
                    standard(db,pg)
                    identifiers(db)
                    limits(db)
                    reply=both(db,EDIT,PROBES[:1],WRITE)
                assert original==contents(db.path)
                mixed_layout(exe,root)
                constraints(exe,root)
                execution_ranges(Path(dest)/mode/'naxus-dbms',root)
                concurrency(Path(dest)/mode/'naxus-dbms',root)
                invalid_reply(db,reply)
                if len(sys.argv)>2:
                    compatibility(exe,Path(sys.argv[2]).resolve(),root)
                print(mode,'all comparison checks passed')
