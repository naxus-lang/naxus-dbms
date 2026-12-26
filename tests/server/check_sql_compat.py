"""Permission failures across protocol versions and optional archived binaries."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

from tests.recovery.sql_transactions import frame
from tests.server.check_sql_preview import cli, direct
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, request, run, send
from tools.build.sql import ROOT

CREATE = 'create table stock(id integer primary key, qty integer)'
ADD = 'insert into stock values(2,8)'
LOOK = 'select * from stock'
DENIED = 'PERMISSION_DENIED'


def versions(db):
    db.init()
    with db.serve():
        db.cli(CREATE,ADMIN)
        before = contents(db.path)
        for key in READ, WRITE, ADMIN:
            with db.api(key) as f:
                assert send(f,request('select 1',1))['rows']==[[1]]
                for sql in (LOOK, ADD, CREATE):
                    assert send(f,request(sql,1))['error']['code']=='UNSUPPORTED'
        with db.api(WRITE) as f:
            for v in (2,3,4,5):
                assert send(f,request(CREATE,v))['error']['code']==DENIED
                if v>=3:
                    assert send(f,request('begin',v))['tx']=='active'
                    assert send(f,request(ADD,v))['outcome']=='pending'
                    for other in (1,2,3,4,5):
                        if other!=v:
                            assert send(f,request('rollback',other))['error']['code']=='UNSUPPORTED'
                    r = send(f,request('commit',v))
                    assert r['tx']=='failed' and r['error']['code']=='TRANSACTION_ABORTED'
                    assert send(f,request('rollback',v))['tx']=='idle'
                assert send(f,request(LOOK,v))['rows']==[]
        assert contents(db.path)==before


def handshake(exe, path):
    # Observe the wire: rejection alone would not prove the body stayed local.
    script = path/'mixed.sql'
    script.write_text(ADD)
    args = [exe,'-d',path,'--json','--sandbox','--diff','-f',script]
    with socket.socket(socket.AF_UNIX) as server, ThreadPoolExecutor(1) as tasks:
        server.bind(str(path/'sql.sock'))
        server.listen()
        server.settimeout(5)
        cases = [(dict(maxVersion=v),[]) for v in (2,3,4,5)]
        cases.append((dict(maxVersion=5,previewVersion=6),['--compare',LOOK]))
        for limit in ('--max-bytes','--timeout-ms'):
            cases.append((dict(maxVersion=5,previewVersion=6,previewDetails=True),[limit,'5000']))
        for caps,flags in cases:
            future = tasks.submit(run,[*args,*flags],WRITE,1)
            with server.accept()[0] as s:
                s.settimeout(5)
                assert s.recv(32,socket.MSG_WAITALL)==WRITE
                s.sendall(frame(dict(v=1,ok=True,**caps)))
                assert not s.recv(1), 'preview data sent without requested capability'
                assert json.loads(future.result().stdout)['error']['code']=='UNSUPPORTED'


def legacy(current, old, version, path):
    for i,(server,client) in enumerate(((old,current),(current,old))):
        db = Database(server,path/str(i))
        caller = Database(client,db.path)
        db.init()
        with db.serve():
            caller.cli(CREATE,ADMIN,version=version)
            before = contents(db.path)
            for sql,key in ((ADD,READ),(CREATE,WRITE)):
                assert caller.cli(sql,key,1,version)['error']['code']==DENIED
            if version>=3:
                sql = ';'.join(['begin',ADD,CREATE,'commit','rollback',LOOK])+';\n'
                p = run([*caller.args,'--json'],WRITE+sql.encode(),1)
                r = [json.loads(line) for line in p.stdout.splitlines()]
                assert [x['tx'] for x in r]==['active','active','failed','failed','idle','idle']
                assert r[2]['error']['code']==DENIED and r[3]['error']['code']=='TRANSACTION_ABORTED'
                assert r[5]['rows']==[]
            assert caller.cli(LOOK,READ,version=version)['rows']==[]
            assert contents(db.path)==before


def preview(current, old, path):
    db = Database(current,path/'db')
    db.init()
    for server,client in ((old,current),(current,old)):
        with Database(server,db.path).serve():
            before = contents(db.path)
            caller = Database(client,db.path)
            for sql,key in ((ADD,READ),(CREATE,WRITE)):
                for execute in (cli,direct):
                    r = execute(caller,'select 1;'+sql,key,DENIED)
                    assert r['completedStatements']==1 and r['confirmedCommits']==0
                    assert r['error']['statement']==2
            assert contents(db.path)==before


if __name__=='__main__':
    archives = [Path(s).resolve(strict=True) for s in sys.argv[1:]]
    if len(archives) not in (0,4,6):
        sys.exit('optional arguments: v2 v3 v4 v5 [M29.9.6.2 M29.9.6.3]')
    for mode in 'debug','release':
        current = ROOT/'out'/mode/'naxus-dbms'
        with TemporaryDirectory() as tmp:
            versions(Database(current,Path(tmp)/'db'))
            handshake(current,Path(tmp))
        for index,old in enumerate(archives):
            with TemporaryDirectory() as tmp:
                if index<4:
                    legacy(current,old,index+2,Path(tmp))
                else:
                    preview(current,old,Path(tmp))
        print(mode,'v1-v5, 7 no-upload cases, bidirectional binaries:',len(archives),'OK')
