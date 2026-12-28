"""Ordinary SQL versus a one-shot v6 preview. Use only disposable DBs."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import socket
import sys
from tempfile import TemporaryDirectory
import time

from tests.concurrency.check_sql_branch import image, setup
from tests.fixtures.cluster import cluster
from tests.recovery.sql_schema import SETUP, CHANGE, model
from tests.recovery.sql_transactions import frame
from tests.server.check_sql_queries import as_text, query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, receive, run, send, wait_for
from tools.build.sql import ROOT, build

EDIT = 'update stock set units=7 where pk=-1'
LOOK = 'select pk,units from stock'
READS = ['select * from stock', 'select pid from stock', 'select amount from stock',
         'select b.k,s.amount from base b left join stock s on b.k=s.pid',
         'select pk,amount from stock where amount=2']
SCRIPT = 'plan.sql'


def pool(db):
    token = int.from_bytes((db.path/'SQL_FORMAT').read_bytes()[8:], 'big')
    return Path(f'/tmp/naxus-sql-{os.geteuid()}-{token:016x}')


def request(text, **options):
    return dict(v=6, id='1', op='preview', sql=text, **options)


def check(r, error):
    assert r['ok'] == (error is None), str(r)[:500]
    if error:
        assert r['error']['code'] == error and not r['error']['retryable'], r
        assert not {'results', 'diff', 'sandboxGeneration'}.intersection(r)
    else:
        assert r['sandbox'] and r['v']==6
        assert r['sourceGeneration']['token'] != r['sandboxGeneration']['token']
        assert r['sandboxGeneration']['seq'] == str(r['confirmedCommits'])
    return r


def direct(db, text, key=ADMIN, error=None, **opts):
    with db.api(key) as f:
        r=send(f,request(text,**opts))
        assert r['id']=='1' and r['v']==6 and r['sandbox']
        assert f.read(1)==b''
        return check(r,error)


def cli(db, text, key=ADMIN, error=None, diff=False, singleTransaction=False):
    root=db.path.parent
    (root/SCRIPT).write_text(text)
    args=[*db.args,'--json','--sandbox','-f',SCRIPT]
    if diff:
        args.append('--diff')
    if singleTransaction:
        args.append('--single-transaction')
    p=run(args,key,2 if error=='OUTCOME_UNKNOWN' else int(bool(error)),cwd=root)
    assert not p.stderr, p.stderr
    return check(json.loads(p.stdout),error)


def delta(before,after):
    # Count from complete physical maps, independently of the transaction log.
    result={k:dict(inserted=0,updated=0,deleted=0) for k in
            ('rows','catalogKeys','indexEntries','allocator')}
    for key in before.keys() | after.keys():
        if before.get(key)==after.get(key):
            continue
        group={16:'allocator',32:'rows',48:'indexEntries'}.get(key[0],'catalogKeys')
        result[group]['inserted' if key not in before else
                      'deleted' if key not in after else 'updated']+=1
    return result


def compare(db,pg):
    root=db.path.parent
    control=Database(db.exe,root/'ordinary')
    setup(control,SETUP)
    text=';'.join([*CHANGE,*READS,*('explain '+q for q in READS)])
    (root/SCRIPT).write_text(text)
    for s in SETUP+CHANGE:
        pg.sql(s)
    with control.serve():
        p=run([*control.args,'--json','-f',SCRIPT],ADMIN,cwd=root)
        normal=[json.loads(line) for line in p.stdout.splitlines()]
    t,seq,_,old=image(db.path/'data')
    new=image(control.path/'data')[3]
    assert old==model(False) and new==model(True)
    before=contents(db.path)
    for execute in direct,cli:
        result=execute(db,text,diff=True)
        assert result['sourceGeneration']==dict(token=str(t),seq=str(seq))
        assert result['currentGeneration']==result['sourceGeneration']
        assert result['diff']==delta(old,new)
        assert result['confirmedCommits']==len(CHANGE)
        assert result['completedStatements']==len(normal)==len(result['results'])
        for a,b in zip(normal,result['results']):
            for field in 'statement command outcome affected tx columns plan indexId'.split():
                assert a.get(field)==b.get(field), (field,a,b)
            if 'rows' in a:
                q=READS[a['statement']-len(CHANGE)-1]
                pg_rows=pg.sql(f"COPY ({q}) TO STDOUT WITH (FORMAT CSV, NULL 'NULL')")
                expected=[tuple(line.split(',')) for line in pg_rows.splitlines()]
                for r in a,b:
                    assert Counter(tuple(map(as_text,x)) for x in r['rows'])==Counter(expected)
        single=execute(db,text,diff=True,singleTransaction=True)
        assert single['diff']==result['diff'] and single['confirmedCommits']==1
        assert [x['statement'] for x in single['results'] if x.get('implicit')]==[0,len(normal)+1]
        assert not pool(db).exists() and contents(db.path)==before
    print('ordinary -f, physical diff, SQL/PG bags including NULL and EXPLAIN OK')


def cases(db):
    before=contents(db.path)
    for execute in direct,cli:
        for key in READ,WRITE,ADMIN:
            assert sorted(execute(db,LOOK,key)['results'][0]['rows'])==[[-1,2],[0,None],[8,3]]
            execute(db,EDIT+' returning *',key,'PERMISSION_DENIED' if key==READ else None)
            execute(db,'drop table stock',key,'PERMISSION_DENIED' if key!=ADMIN else None)
        text=(';;-- ;\n/* ; */ begin;delete from stock;rollback;'+EDIT+';'
              'update stock set units=2 where pk=-1;insert into stock values(7,3);'
              'delete from stock where pk=7;delete from stock where pk=0;'
              'insert into stock values (0,null);'+LOOK)
        r=execute(db,text,diff=True)
        assert r['diff']==delta({},{}), r
        assert r['confirmedCommits']==6 and sorted(r['results'][-1]['rows'])==[[-1,2],[0,None],[8,3]]
        execute(db,LOOK+' order by pk',error='UNSUPPORTED')
        assert execute(db,'/* empty */;;',singleTransaction=True)['confirmedCommits']==0
        text=EDIT+';\r\n-- ;\n/* 確認 */ insert into stock values (0,3);delete from stock;'
        for single in False,True:
            r=execute(db,text,error='DUPLICATE_KEY',singleTransaction=single,diff=True)
            assert r['confirmedCommits']==int(not single) and r['completedStatements']==1
            assert r['error']==dict(statement=2,line=3,column=10,code='DUPLICATE_KEY',
                                    retryable=False,byteOffset=text.encode().index(b'insert')),r
            r=execute(db,EDIT+';\nselect 1/0;',error='DIVISION_BY_ZERO',singleTransaction=single)
            assert r['error']['byteOffset']==len(EDIT)+10,r
            assert r['error']['statement']==2
        for word in 'begin','rollback','commit':
            r=execute(db,EDIT+';'+word,error='EXPLICIT_TRANSACTION',singleTransaction=True)
            assert r['confirmedCommits']==0 and r['error']['statement']==2
        for tail,err in [('begin;'+EDIT,'UNFINISHED_TRANSACTION'), ('/*','SYNTAX_ERROR'),
                         (r'\dt','UNSUPPORTED'),('select 1 from absent','UNKNOWN_TABLE')]:
            r=execute(db,EDIT+';'+tail,error=err)
            assert r['confirmedCommits']==1 and r['error']['statement']==(4 if tail.startswith('begin') else 2)
    assert contents(db.path)==before
    print('direct API and CLI roles, transactions, net changes, UTF-8 file positions OK')


def wire(db):
    before=contents(db.path)
    scratch=pool(db)
    for seg in 'a','b':
        wal=db.path/'data/wal.d'/seg
        assert not wal.stat().st_size
        try:
            wal.write_bytes(b'unpublished')
            dirty=contents(db.path)
            direct(db,EDIT,error='RECOVERY_REQUIRED')
            assert contents(db.path)==dirty and not scratch.exists()
        finally:
            os.truncate(wal,0)
    scratch.symlink_to(db.path,target_is_directory=True)
    try:
        direct(db,EDIT,error='STORAGE_ERROR')
        assert scratch.is_symlink()
    finally:
        scratch.unlink()
    scratch.mkdir(mode=0o700)
    try:
        direct(db,EDIT,error='STORAGE_ERROR')
        assert scratch.is_dir() and not list(scratch.iterdir())
    finally:
        scratch.rmdir()
    for field in ['file','path','promote','apply','compare','directory','singleTransaction','diff']:
        direct(db,EDIT,error='INVALID_INPUT',**{field:'x'})
    with db.api(ADMIN) as f:
        assert send(f,dict(v=6,id='1',op='execute',sql=EDIT))['error']['code']=='UNSUPPORTED'
        assert send(f,request(EDIT)|dict(v=5))['error']['code']=='UNSUPPORTED'
        query(f,'begin')
        query(f,EDIT)
        r=send(f,request(EDIT))
        assert r['error']['code']=='TRANSACTION_ACTIVE' and r['tx']=='failed'
        assert r['sandbox'] and not r['completedStatements'] and not r['confirmedCommits']
        query(f,'commit','TRANSACTION_ABORTED')
        query(f,'rollback')
    for bad in [dict(offset=1),dict(op='execute'),dict(id='2'),dict(v=5),dict(path='x')]:
        with db.api(ADMIN) as f:
            f.write(frame(request(EDIT,more=True)))
            f.flush()
            assert not pool(db).exists()
            part=dict(op='previewPart',id='1',v=6,sql=';'+LOOK,offset=len(EDIT))
            assert send(f,part|bad)['error']['code']=='INVALID_INPUT'
    with db.api(WRITE) as f:
        f.write(frame(request(EDIT,more=True)))
        f.flush()
        assert not pool(db).exists()
        # The source is still free, including a different preview.
        assert sorted(direct(db,LOOK)['results'][0]['rows'])[0]==[-1,2]
    with db.api(WRITE) as f:
        f.write(frame(request(EDIT))+frame(dict(v=5,id='2',op='execute',sql=EDIT)))
        f.flush()
        assert receive(f)['confirmedCommits']==1
        try:
            assert not f.read(1)
        except ConnectionResetError:
            pass
    root=db.path.parent
    for invalid in [b'\xff',b'\xe3\x81',b'\0',b'\xed\xa0\x80',b'\xf4\x90\x80\x80']:
        (root/SCRIPT).write_bytes(EDIT.encode()+b';--'+invalid)
        p=run([*db.args,'--json','--sandbox','-f',SCRIPT],ADMIN,1,cwd=root)
        assert json.loads(p.stdout)['error']['code']=='INVALID_FILE'
    (root/SCRIPT).write_text(EDIT)
    for options in [['--diff','-f',SCRIPT],['--sandbox','-c',EDIT],['--sandbox'],
                    ['--sandbox','-f','-'],['--sandbox','--compare',LOOK,'-f',SCRIPT]]:
        run([*db.args,*options],ADMIN,1,cwd=root)
    read_fd,write_fd=os.pipe()
    try:
        os.write(write_fd,READ)
        p=run([*db.args,'--sandbox','--diff','-f','-','--key-fd',str(read_fd)],
              LOOK.encode(),pass_fds=(read_fd,))
        assert b'SANDBOX' in p.stdout and b'NULL' in p.stdout and b'indexEntries' in p.stdout
    finally:
        os.close(read_fd)
        os.close(write_fd)
    (root/SCRIPT).write_text(EDIT+';\ninsert into stock values(0,7)')
    p=run([*db.args,'--sandbox','-f',SCRIPT],ADMIN,1,cwd=root)
    assert b'statement 2 at 2:1' in p.stderr and b'DUPLICATE_KEY' in p.stderr
    assert before==contents(db.path)
    print('one-shot, active transaction, partial upload, strict fields and stdin OK')


def limits(db):
    before=contents(db.path)
    assert cli(db,';'*(2**20-len(EDIT))+EDIT)['confirmedCommits']==1
    cli(db,';'*(2**20+1),error='LIMIT_EXCEEDED')
    # Split in a UTF-8 character near the end of the CLI's first frame.
    assert cli(db,';'*8188+'/* 確認 */'+EDIT)['confirmedCommits']==1
    with db.api(ADMIN) as f:
        f.write(frame(request(';'*8192,more=True)))
        for i in range(1,129):
            f.write(frame(dict(v=6,id='1',op='previewPart',sql=';'*8192,
                               offset=i*8192,more=i<128)))
        f.flush()
        check(receive(f),'LIMIT_EXCEEDED')
    for execute in direct,cli:
        assert execute(db,EDIT.ljust(8192))['confirmedCommits']==1
        execute(db,EDIT.ljust(8193),error='LIMIT_EXCEEDED')
        r=execute(db,'select 1;'*1025,error='LIMIT_EXCEEDED',singleTransaction=True)
        assert r['error']['statement']==1025 and r['completedStatements']==0
        r=execute(db,'select 1;'*700,error='LIMIT_EXCEEDED')
        assert 1<r['error']['statement']<700 and not r['confirmedCommits']
        init='create table mass(k integer primary key,x integer);insert into mass values '+','.join(
            f'({i},{i})' for i in range(300))+';'
        step='update mass set x=x+1 where k=2;'
        r=execute(db,init+'begin;'+step*64+'commit;',diff=True)
        assert r['confirmedCommits']==3 and r['diff']['rows']['inserted']==300
        for work in [step*65,'update mass set x=x+1;'*17]:
            r=execute(db,init+'begin;'+work+'commit;',error='LIMIT_EXCEEDED',diff=True)
            assert r['confirmedCommits']==2
    assert contents(db.path)==before and not pool(db).exists()
    print('1 MiB, UTF-8 chunks, 8192 bytes, statements, total reply, 64 operations and 128 KiB OK')


def faults(exe,root):
    db=Database(exe,root/'fault')
    setup(db,SETUP)
    gate=root/'gate'
    scratch=pool(db)
    before=contents(db.path)
    # Pause inside the first SELECT after the full migration. Compare the
    # actual private tree, not just counts produced by the implementation.
    with db.serve(NX_SQL_READ_GATE=str(gate)),db.api(ADMIN) as f:
        f.write(frame(request(';'.join([*CHANGE,READS[0]]),diff=True)))
        f.flush()
        wait_for(gate.exists)
        initial=image(db.path/'data')
        child=image(scratch/'branch',initial[2])
        assert child[1]==len(CHANGE) and child[3]==model(True)
        assert initial[3]==model(False) and contents(db.path)==before
        gate.unlink()
        result=receive(f)
        assert result['diff']==delta(initial[3],child[3])
    for flag,error in [('tx-staged','INTERNAL_ERROR'),('wal-sync','OUTCOME_UNKNOWN'),
                       ('renamed','OUTCOME_UNKNOWN'),('reply-before','OUTCOME_UNKNOWN')]:
        with db.serve(NX_BULK_KILL=flag):
            if flag!='reply-before':
                r=direct(db,EDIT+';drop table stock;',error=error)
                assert r['confirmedCommits']==0
            cli(db,EDIT+';drop table stock;',error=error)
        assert not scratch.exists() and contents(db.path)==before
    with db.serve(NX_BRANCH_SMALL='1'):
        assert direct(db,EDIT,error='LIMIT_EXCEEDED')['confirmedCommits']==0
    for flag in 'NX_PREVIEW_FEW_KEYS','NX_PREVIEW_FEW_BYTES':
        with db.serve(**{flag:'1'}):
            r=direct(db,EDIT,error='LIMIT_EXCEEDED',diff=True)
            assert r['confirmedCommits']==0
            assert cli(db,EDIT)['confirmedCommits']==1
        assert before==contents(db.path)
    # Stop at a private commit, before the next statement, without guessing timing.
    for case in 'close','worker','guard','timeout','busy','writer':
        options={'NX_PREVIEW_GATE':str(gate)}
        if case=='timeout':
            options.update(NX_BRANCH_SHORT='1')
        token,seq,nodes,old=image(db.path/'data')
        with db.serve(**options):
            with db.api(ADMIN) as f:
                f.write(frame(request(EDIT+';'+LOOK,diff=True)))
                f.flush()
                wait_for(lambda: gate.exists() and gate.stat().st_size)
                worker,guard=map(int,gate.read_text().split())
                branch=image(scratch/'branch',nodes)
                assert branch[1]==1 and branch[0]!=token
                assert delta(old,branch[3])['rows']==dict(updated=1,inserted=0,deleted=0)
                assert before==contents(db.path)
                direct(db,EDIT,error='BUSY')
                if case=='writer':
                    other='update stock set units=9 where pk=-1'
                    db.cli(other,WRITE)
                    gate.unlink()
                    r=receive(f)
                    assert sorted(r['results'][1]['rows'])==[[-1,7],[0,None],[8,3]]
                    assert r['sourceGeneration']==dict(token=str(token),seq=str(seq))
                    assert r['currentGeneration']==dict(token=str(token),seq=str(seq+1))
                    assert r['diff']==delta(old,branch[3])
                    control=Database(exe,root/'writer')
                    setup(control,[*SETUP,other])
                    current=image(db.path/'data')
                    assert current[:2]==(token,seq+1) and current[3]==image(control.path/'data')[3]
                elif case=='busy':
                    fd=os.open(db.path/'data',os.O_RDONLY|os.O_DIRECTORY)
                    try:
                        fcntl.flock(fd,fcntl.LOCK_EX)
                        gate.unlink()
                        r=receive(f)
                        assert r['ok'] and r['currentGeneration'] is None
                    finally:
                        os.close(fd)
                elif case=='close':
                    f.close()
                elif case=='worker':
                    os.kill(worker,signal.SIGKILL)
                    assert not f.read(1)
                elif case=='guard':
                    os.kill(guard,signal.SIGKILL)
                    gate.unlink()
                    check(receive(f),'CANCELLED')
                else:
                    r=check(receive(f),'PREVIEW_TIMEOUT')
                    assert r['confirmedCommits']==r['completedStatements']==1
                    assert not f.read(1)
            gate.unlink(missing_ok=True)
            if case!='guard':
                wait_for(lambda: not scratch.exists())
        if case=='guard':
            assert (scratch/'branch/lease').exists()
        with db.serve():
            assert not scratch.exists()
            assert sorted(db.cli(LOOK)['rows'])[0]==[-1,9 if case=='writer' else 2]
        if case!='writer':
            assert contents(db.path)==before
    print('WAL faults, unknown, disconnect, contention, forced termination, timeout, recovery and writer OK')


def compatibility(exe,old,legacy,root):
    for i,(server,version) in enumerate(((old,5),(legacy,3))):
        if not server:
            continue
        db=Database(server,root/f'v{version}')
        db.init()
        client=Database(exe,db.path)
        with db.serve():
            db.cli(SETUP[1],ADMIN,version=version)
            db.cli(SETUP[4],ADMIN,version=version)
            before=contents(db.path)
            cli(client,EDIT,error='UNSUPPORTED')
            with socket.socket(socket.AF_UNIX) as s:
                s.settimeout(5)
                s.connect(str(db.endpoint))
                s.sendall(ADMIN)
                with s.makefile('rwb') as f:
                    assert 'previewVersion' not in receive(f)
                    assert send(f,request(EDIT))['error']['code']=='UNSUPPORTED'
            assert contents(db.path)==before
        with client.serve():
            if version==3:
                cli(client,EDIT,error='UNSUPPORTED')
            else:
                assert direct(client,EDIT)['confirmedCommits']==1
            assert db.cli('select units from stock where pk=-1',version=version)['rows']==[[2]]
        assert contents(db.path)==before
        print('v',version,'preview refusal, old client, database reopen OK')


def replies(exe,root):
    root=root/'fake'
    root.mkdir(mode=0o700)
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(root/'sql.sock'))
        server.listen()
        server.settimeout(5)
        for case in 'old','partial','bad','header','split','delayed':
            print(exe.parent.name,'mock preview response',case,flush=True)
            with ThreadPoolExecutor(1) as tasks:
                error={'old':'UNSUPPORTED','delayed':'SYNTAX_ERROR'}.get(case,'OUTCOME_UNKNOWN')
                client=tasks.submit(cli,Database(exe,root),EDIT,WRITE,error)
                with server.accept()[0] as s:
                    s.settimeout(5)
                    assert s.recv(32,socket.MSG_WAITALL)==WRITE
                    hello=dict(v=1,ok=True,maxVersion=5)
                    if case!='old':
                        hello.update(previewVersion=6)
                    s.sendall(frame(hello))
                    with s.makefile('rwb') as f:
                        if case!='old':
                            assert receive(f)==request(EDIT,singleTransaction=False,diff=False)
                            if case=='partial':
                                s.sendall(frame(dict(ok=True))[:5])
                            elif case=='header':
                                s.sendall(frame(dict(ok=True))[:3])
                            elif case=='split':
                                data=frame(dict(ok=True))
                                s.sendall(data[:4])
                                s.sendall(data[4:5])
                            elif case=='delayed':
                                # A complete error may straddle several readiness checks.
                                data=frame(dict(v=6,id='1',sandbox=True,ok=False,
                                                completedStatements=0,confirmedCommits=0,
                                                error=dict(code=error,retryable=False)))
                                s.sendall(data[:2])
                                time.sleep(.12)
                                s.sendall(data[2:5])
                                time.sleep(.12)
                                s.sendall(data[5:])
                            else:
                                s.sendall(frame(dict(v=6,id='1',sandbox=True,ok=True,results=[])))
                            # A v6 preview server closes after its single reply.
                            # Keep reading to detect any extra request.
                            s.shutdown(socket.SHUT_WR)
                        client.result()
                        assert not f.read(1),'unexpected SQL or retry'
                        assert not select.select([server],[],[],0)[0],'unexpected reconnect'
    print('no upload on old handshake, truncated or invalid reply, no automatic retry OK')


if __name__=='__main__':
    old=Path(sys.argv[2]).resolve() if len(sys.argv)>2 else None
    legacy=Path(sys.argv[3]).resolve() if len(sys.argv)>3 else None
    with TemporaryDirectory() as dest:
        build(Path(sys.argv[1]),output=Path(dest),faults=True)
        for mode in 'debug','release':
            exe=ROOT/'out'/mode/'naxus-dbms'
            with TemporaryDirectory(dir='/tmp') as tmp:
                root=Path(tmp)
                empty=Database(exe,root/'empty')
                empty.init()
                initial=contents(empty.path)
                with empty.serve():
                    assert empty.cli(r'\dt')['rows']==[]
                    r=cli(empty,SETUP[0]+';'+SETUP[3],diff=True)
                    assert r['diff']['rows']['inserted']==2
                    assert empty.cli(r'\dt')['rows']==[]
                assert contents(empty.path)==initial
                db=Database(exe,root/'source')
                setup(db,SETUP)
                print(mode)
                with db.serve(),cluster() as pg:
                    compare(db,pg)
                    cases(db)
                    wire(db)
                    limits(db)
                faults(Path(dest)/mode/'naxus-dbms',root)
                compatibility(exe,old,legacy,root)
                replies(exe,root)
