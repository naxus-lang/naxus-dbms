"""Feed structurally valid trees to SQL startup, including gaps and broken catalog links."""
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory

from tests.integration.check_bulk import pack
from tests.concurrency.check_sql_tree import u32
from tests.recovery.sql_schema import meta, table, field, descriptor
from tests.server.sql_fixture import ADMIN, Database, run
from tools.build.sql import ROOT


def check(mode):
    directory=ROOT/'out'/mode
    def probe(model, valid=False):
        with TemporaryDirectory() as tmp:
            db=Database(directory/'naxus-dbms',Path(tmp))
            data=db.path/'data'
            data.mkdir(mode=0o700)
            for cmd,payload in [('load-reuse',pack(sorted(model.items()))),('tx-view',b'')]:
                sp.run([directory/'kv-bulk',cmd],input=payload,capture_output=True,
                       cwd=data,timeout=10,check=True)
            (db.path/'SQL_FORMAT').write_bytes(b'NXSQL002'+(data/'tree.nxb').read_bytes()[4:12])
            for f in db.path.rglob('*'):
                f.chmod(0o700 if f.is_dir() else 0o600)
            if not valid:
                run([*db.args,'serve'],ADMIN,1)
                return
            with db.serve():
                assert db.cli(r'\dt')['rows']==[[2,'t']]
                assert db.cli('create table other(k integer primary key)',ADMIN,1)['error']['code']=='LIMIT_EXCEEDED'
                assert db.cli('alter table t add column n integer',ADMIN,1)['error']['code']=='LIMIT_EXCEEDED'

    high=2**32-1
    good={b'\x10':meta(high,1,0,0,2,0)}
    table(good,2,b't',field(b'k',1,2,1),field(b'x',high),maximum=high)
    probe(good,True)
    duplicate = dict(good)
    table(duplicate,2,b't',field(b'k',1,2,1),field(b'x',2,1,1))
    probe(duplicate)
    for k in (b'\x11t',b'\x12'+u32(2)):
        probe({key:v for key,v in good.items() if key!=k})
    probe(good|{b'\x11t':u32(1)})
    probe(good|{b'\x10':meta(high,2,0,0,2,0)})
    probe(good|{b'\x10':meta(high,1,1,1,2,0)})
    for kind,owner,col,idx,target,ref in [(1,2,4,1,0,0),(1,1,1,1,0,0),
                                          (4,2,1,0,3,1),(4,2,1,0,2,high)]:
        key=(b'\x13' if idx else b'\x14')+u32(1 if idx else 2)
        probe(good|{b'\x10':meta(high,1,idx,idx,2,1-idx),
                    key:descriptor(kind,owner,col,b'r',idx,target,ref)})
    print(mode,'sparse catalog, exhausted IDs, missing definitions and invalid references OK')


if __name__=='__main__':
    for mode in ('debug','release'):
        check(mode)
