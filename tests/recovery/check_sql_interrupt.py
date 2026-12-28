"""Interrupt real v5 sessions at known points on either side of WAL admission."""
import json
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image, setup
from tests.recovery.sql_schema import CHANGE, SETUP, model
from tests.recovery.sql_transactions import frame
from tests.regression.check_reuse import audit
from tests.server.check_sql_preview_limits import pids
from tests.server.check_sql_queries import query
from tests.server.sql_fixture import ADMIN, WRITE, Database, request, run, wait_for
from tools.build.sql import build


def stopped(db, root, after, event):
    setup(db, SETUP)
    path = db.path/'data'
    token, seq, _, initial = image(path)
    assert initial==model(False)
    peak = root/'publish'
    options = dict(NX_SQL_PEAK=str(peak)) if after else dict(NX_SQL_BARRIER='1')

    def reached():
        if after:
            _, worker = pids(peak)
            assert any(p.read_bytes().startswith(b'NWS6') for p in (path/'wal.d').iterdir())
            return peak, worker
        gate = wait_for(lambda: next(db.path.glob('.writer.*'),None))
        return gate, int(gate.suffix[1:])

    with db.serve(**options):
        if event=='disconnect':
            with db.api(ADMIN) as f:
                query(f,'begin')
                for sql in CHANGE:
                    assert query(f,sql)['outcome']=='pending'
                f.write(frame(request('commit',5)))
                f.flush()
                gate, _ = reached()
            gate.unlink()
        else:
            script = root/'transaction.sql'
            script.write_text(';'.join(['begin',*CHANGE,'commit','delete from stock']))
            with sp.Popen([*db.args,'--json','-f',script], stdin=sp.PIPE,
                          stdout=sp.PIPE,stderr=sp.PIPE) as proc:
                proc.stdin.write(ADMIN)
                proc.stdin.close()
                gate, worker = reached()
                try:
                    if event=='interrupt':
                        proc.send_signal(signal.SIGINT)
                        assert proc.wait(timeout=5)==-signal.SIGINT
                    else:
                        os.kill(worker, signal.SIGKILL)
                finally:
                    gate.unlink()
                if event=='kill':
                    # Even before admission the client cannot infer that from EOF.
                    assert proc.wait(timeout=5)==2
                replies = [json.loads(line) for line in proc.stdout]
                assert len(replies)==1+len(CHANGE)+int(event=='kill')
                assert all(r['ok'] and r['tx']=='active' for r in replies[:1+len(CHANGE)])
                if event=='kill':
                    assert replies[-1]['error']==dict(code='OUTCOME_UNKNOWN',retryable=False)
                    assert replies[-1]['confirmedCommits']==0
    for _ in range(2):
        with db.serve():
            r = db.cli(r'\dt')
            assert r['generation']==dict(token=str(token),seq=str(seq+int(after)))
            assert db.cli(r'\di')['rows']==([[2,'lookup',2,2,False,None],[3,'single',2,2,True,6]]
                                            if after else [[1,'old_idx',2,2,False,None]])
            assert image(path)[3]==model(after)
            audit(path,model(after))


def ambiguous(exe, root):
    # Same relative generation, schema, rows and index after two different
    # histories. Observing these facts cannot attribute a write to the caller.
    observations = []
    for point in 'wal-half','reply-part':
        db = Database(exe,root/point)
        setup(db,SETUP)
        token,seq,_,_ = image(db.path/'data')
        script = root/'lost.sql'
        script.write_text('update stock set units=7 where pk=-1;delete from stock;')
        with db.serve(NX_BULK_KILL=point):
            p = run([*db.args,'--json','-f',script],WRITE,2)
            r = json.loads(p.stdout)
            assert r['statement']==1 and r['confirmedCommits']==0
            assert r['outcome']=='unknown' and r['error']==dict(code='OUTCOME_UNKNOWN',retryable=False)
        with db.serve():
            applied = point=='reply-part'
            assert db.cli('select units from stock where pk=-1')['rows']==[[7 if applied else 2]]
            if not applied:
                db.cli('update stock set units=6 where pk=-1',ADMIN)
            db.cli('update stock set units=9 where pk=-1',ADMIN)
        with db.serve():
            generation = db.cli(r'\d stock')['generation']
            assert generation==dict(token=str(token),seq=str(seq+2))
            assert db.cli('select pk from stock where units=9')['rows']==[[-1]]
            observations.append(image(db.path/'data')[3])
    assert observations[0]==observations[1]


if __name__=='__main__':
    with TemporaryDirectory() as tmp:
        build(Path(sys.argv[1]),output=Path(tmp),faults=True)
        for profile in ('debug','release'):
            exe = Path(tmp)/profile/'naxus-dbms'
            for after in (False,True):
                for event in ('interrupt','disconnect','kill'):
                    with TemporaryDirectory() as folder:
                        root = Path(folder)
                        stopped(Database(exe,root/'db'),root,after,event)
            with TemporaryDirectory() as folder:
                ambiguous(exe,Path(folder))
            print(profile,'6 stops, double restart, independent schema audit and ambiguous histories OK')
