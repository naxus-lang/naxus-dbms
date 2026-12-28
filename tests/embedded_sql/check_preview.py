"""Private SQL changes never reach the mounted source, even on interruption."""
import json
from pathlib import Path
import select
import signal
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded_sql.preview_cases import cases, transactions, limits, scale, trial, discarded
from tests.embedded_sql.sessions import states
from tests.embedded_sql.storage_fixture import (
    App, MEMORY, TEMP, SETUP, CHANGE, group, audit, private_db, server_group, verify_server)
from tests.server.check_sql_preview import direct, EDIT, LOOK
from tests.server.check_sql_tables import contents
from tools.build.embedded import ROOT, build


def snapshot(path):
    def stamp(p):
        st = p.stat()
        return st.st_ino,st.st_size,st.st_mtime_ns,st.st_mode
    return contents(path),{p.relative_to(path): stamp(p) for p in [path,*path.rglob("*")]}


def protection(app,path):
    app.ok(path,group(SETUP))
    token = audit(path,False)
    before = snapshot(path)
    # Stop inside build_details after the private DDL and DML and after
    # collecting original values. Neither a copy nor a dirty WAL may appear.
    with sp.Popen(**app.command(path,[trial(*CHANGE,kind="H")]),stdin=sp.PIPE) as child:
        try:
            assert select.select([child.stdout],[],[],10)[0]
            assert child.stdout.readline()==b"ready\n",child.poll()
            assert snapshot(path)==before and not list(app.scratch.iterdir())
            app.run(path,code=8)
            out,err=child.communicate(b"X",timeout=10)
            assert not child.returncode and not err and out.splitlines()[0]==b"0",(out,err)
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
    assert snapshot(path)==before
    commands = [trial(*CHANGE),trial(EDIT,"commit"),trial(EDIT,"delete from missing"),
                trial(*(CHANGE*6)),trial(EDIT,kind="T"),*(trial(*CHANGE,kind=k) for k in "CDAF")]
    expected = [None,"UNSUPPORTED","UNKNOWN_TABLE","LIMIT_EXCEEDED","TRANSACTION_TIMEOUT"]+["CANCELLED"]*4
    for cmd,code in zip(commands,expected,strict=True):
        reply, = app.run(path,[cmd])
        assert states([reply])==[code]
        assert snapshot(path)==before and not list(app.scratch.iterdir())
        audit(path,False,token)
    for point in ("begin","step","diff","details","finish"):
        app.run(path,[trial(*CHANGE)],stop=point,code=-signal.SIGKILL)
        assert snapshot(path)==before
        audit(path,False,token)
    # Reuse the same handle repeatedly, including interrupted before-image
    # and detail collection. No state may escape into the next invocation.
    again = app.run(path,[trial(*CHANGE,kind=k) for k in "DAP"*20])
    assert states(again)==["CANCELLED","CANCELLED",None]*20
    assert snapshot(path)==before
    # A real uncommitted suffix must still be removed during open.
    nodes, = (path/"data").glob("nodes.*")
    with nodes.open("ab") as f:
        f.write(b"abandoned")
    app.ok(path,[trial(LOOK)])
    assert contents(path)==before[0]
    audit(path,False,token)
    print("persistent bytes, inode, size, mtime, live lock, 5 kills and 60 repeated calls OK",flush=True)


def interruption(app):
    for path in (MEMORY,TEMP):
        read = app.run(path,[*group(SETUP),trial(*CHANGE,kind="R"),LOOK])
        discarded(read[-2],read[-1]["generation"],"INTERNAL_ERROR")
        assert sorted(read[-1]["rows"])==[[-1,2],[0,None],[8,3]]
        for point in ("begin","step","diff","details","finish"):
            app.run(path,[*group(SETUP),trial(*CHANGE)],stop=point,code=-signal.SIGKILL)
            assert not list(app.scratch.iterdir())
            assert not app.ok(path,["@tables"])[0]["rows"]
    path = app.home/"unknown"
    rs = app.run(path,[*group(SETUP),"begin",*CHANGE,"@fault","commit",trial(LOOK),LOOK])
    assert states(rs)[-3:]==["OUTCOME_UNKNOWN"]*3
    read, = app.ok(path,["select * from stock"])
    assert read["generation"]["seq"]=="2"
    audit(path,True)
    print("10 transient kills and prior unknown outcome preserved without retry OK",flush=True)


def interchange(app,server):
    with private_db(server) as db:
        db.init()
        server_group(db,SETUP)
        token = audit(db.path,False)
        with db.serve():
            reference = direct(db,";".join(CHANGE),singleTransaction=True,diff=True,details=True)
        before = snapshot(db.path)
        actual, = app.ok(db.path,[trial(*CHANGE)])
        discarded(actual,reference["sourceGeneration"])
        for key in ("diff","details"):
            assert actual[key]==reference[key],(actual[key],reference[key])
        app.run(db.path,[trial(*CHANGE)],stop="finish",code=-signal.SIGKILL)
        assert snapshot(db.path)==before
        verify_server(db,False,token)
        assert app.ok(db.path,group(CHANGE))[-1]["generation"]["seq"]=="2"
        verify_server(db,True,token)
    print(server,"same v6 diff and details, server reopen after kill, independent commit OK",flush=True)


def main(sdk,servers):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        base = Path(tmp)
        exe = base/"probe"
        build(sdk,ROOT/"examples/embedded-sql-preview",exe,sql=True)
        run = sp.run([exe],cwd=base,capture_output=True,check=True,timeout=10)
        assert not run.stderr
        preview,original = map(json.loads,run.stdout.splitlines())
        discarded(preview,original["generation"])
        assert original["rows"]==[[1,7]] and preview["results"][1]["rows"]==[[1,10]]
        app = App(exe,base)
        for faults in (False,True):
            build(sdk,ROOT/"tests/embedded_sql",exe,sql=True,stops=faults,faults=faults)
            for path in (MEMORY,TEMP,base/f"cases-{faults}"):
                cases(app,path,faults)
        for i,path in enumerate((MEMORY,TEMP,base/"tx")):
            transactions(app,path)
            limits(app,base/"limits" if i==2 else path)
            scale(app,base/"scale" if i==2 else path)
        protection(app,base/"protected")
        interruption(app)
        for server in servers:
            interchange(app,server)
        assert not list(app.scratch.iterdir())


if __name__=="__main__":
    main(Path(sys.argv[1]),[Path(p).resolve() for p in sys.argv[2:]])
