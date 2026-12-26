"""Interrupt the third private commit while another writer may change the same key."""
import json
import os
from pathlib import Path
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image, setup
from tests.recovery.sql_schema import CHANGE, SETUP, model
from tests.regression.check_reuse import audit
from tests.server.check_sql_preview import check, direct, pool
from tests.server.check_sql_preview_limits import command, pids, released, start
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, READ, WRITE, Database, receive, wait_for
from tools.build.sql import build

EDIT = 'update stock set units={} where pk=-1'
LOOK = 'select units from stock where pk=-1'
STEPS = [EDIT.format(7), EDIT.format(8), 'begin', *CHANGE]
TEXT = ';\n'.join([*STEPS, 'commit', 'delete from stock'])


def interrupt(db, event, concurrent, expected):
    setup(db,SETUP)
    before = contents(db.path)
    token, seq, _, initial = image(db.path/'data')
    assert initial==model(False)
    gate = db.path.parent/'peak'

    def pending():
        nonlocal before
        engine, worker = pids(gate)
        logs = pool(db)/'branch'/'wal.d'
        assert any(p.read_bytes().startswith(b'NWR5') for p in logs.iterdir())
        assert contents(db.path)==before
        if concurrent:
            assert db.cli(EDIT.format(9),WRITE)['outcome']=='committed'
            before = contents(db.path)
        return engine, worker

    with db.serve(NX_PREVIEW_PEAK=str(gate),NX_SQL_PEAK_SEQ='3'):
        result = None
        if event in ('disconnect','kill','deadline'):
            with db.api(ADMIN) as f:
                start(f,TEXT,diff=True,details=True,compare=[LOOK],
                      timeoutMs=1500 if event=='deadline' else 20000)
                engine, _ = pending()
                if event=='kill':
                    os.kill(engine,signal.SIGKILL)
                if event!='disconnect':
                    result = receive(f)
                    assert not f.read(1)
        else:
            with sp.Popen(command(db,TEXT,'--diff','--compare',LOOK),
                          stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as proc:
                proc.stdin.write(ADMIN)
                proc.stdin.close()
                engine, worker = pending()
                if event=='interrupt':
                    proc.send_signal(signal.SIGINT)
                    assert proc.wait(timeout=5)==-signal.SIGINT
                else:
                    os.kill(worker if event=='lost' else engine,signal.SIGKILL)
                    assert proc.wait(timeout=5)==2
                    result = json.loads(proc.stdout.read())
        if result is not None:
            check(result,'OUTCOME_UNKNOWN')
            assert result['sandbox'] and result['outcome']=='unknown'
            assert not {'details','comparisons'}.intersection(result)
            if event=='lost':
                # Local fallback on EOF cannot invent server-side counts.
                assert not {'confirmedCommits','completedStatements'}.intersection(result)
            else:
                assert result['sourceGeneration']==dict(token=str(token),seq=str(seq))
                assert result['confirmedCommits']==2 and result['completedStatements']==len(STEPS)
                assert result['error']['statement']==result['error']['line']==len(STEPS)+1
        wait_for(lambda: not pool(db).exists())
        gate.unlink()
        released(db,before)
        assert db.cli(LOOK)['rows']==[[9 if concurrent else 2]]
    for _ in range(2):
        with db.serve():
            assert not pool(db).exists()
            current = image(db.path/'data')
            assert current[:2]==(token,seq+int(concurrent))
            reference = expected if concurrent else initial
            assert current[3]==reference
            audit(db.path/'data',reference)
            assert direct(db,LOOK,READ)['results'][0]['rows']==[[9 if concurrent else 2]]
            assert contents(db.path)==before


if __name__=='__main__':
    with TemporaryDirectory() as tmp:
        build(Path(sys.argv[1]),output=Path(tmp),faults=True)
        for profile in ('debug','release'):
            exe = Path(tmp)/profile/'naxus-dbms'
            control = Database(exe,exe.parent/'control')
            setup(control,[*SETUP,EDIT.format(9)])
            expected = image(control.path/'data')[3]
            for concurrent in False,True:
                for event in ('disconnect','interrupt','kill','cli-kill','lost','deadline'):
                    with TemporaryDirectory() as folder:
                        interrupt(Database(exe,Path(folder)/'db'),event,concurrent,expected)
                print(profile,'third private commit, 6 interruptions, double restart OK, writer',concurrent)
