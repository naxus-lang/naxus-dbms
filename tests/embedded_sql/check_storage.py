"""In-process SQL storage, ownership, compatibility and same-mode recovery."""
from contextlib import contextmanager
import argparse
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import subprocess as sp
from tempfile import TemporaryDirectory

from tests.embedded_sql.check_memory import normalized
from tests.embedded_sql.preview_cases import trial
from tests.embedded_sql.recovery import continued, corrupt, interrupted_redo, recover, pending
from tests.embedded_sql.sessions import VALUES, states
from tests.embedded_sql.pipeline import latest, interrupted, bounded
from tests.embedded_sql.explicit_batch import explicit_batch
from tests.embedded_sql.storage_fixture import (
    App, MEMORY, TEMP, SETUP, CHANGE, group, audit, private_db, server_group,
    verify_server, verify_app)
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import READ, ADMIN, run
from tools.build.embedded import ROOT, build
from tools.build.sql import build as build_server


@contextmanager
def held(app, path, after=(), *, warm=()):
    with sp.Popen(**app.command(path,[*warm,"@hold",*after]),stdin=sp.PIPE) as child:
        try:
            assert select.select([child.stdout],[],[],10)[0]
            for _ in warm:
                assert child.stdout.readline()==b"0\n"
                assert json.loads(child.stdout.readline())["ok"]
            assert child.stdout.readline()==b"ready\n", child.poll()
            yield child
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)


def release(child):
    out, err = child.communicate(b"X", timeout=15)
    assert child.returncode==0 and not err, (child.returncode,err,out[-300:])
    return out


def modes(app):
    # Compare identical application requests, including bound NULL and plans.
    commands = [cmd for cmd,_ in VALUES] + ["create index idx on t(v)", "@tables",
                "@indexes", "@d t", "begin", "delete from t", "rollback", "select * from t"]
    persistent = app.home/"データ"
    baseline = None
    for path in (MEMORY,TEMP,persistent):
        replies = app.ok(path,commands+["@reopen","@tables"])
        actual = list(map(normalized,replies[:-1]))
        if baseline is None:
            baseline = actual
        assert baseline == actual
        assert replies[-1]["rows"] == ([[1,"t"]] if path==persistent else [])
        assert not list(app.scratch.iterdir())
    read = "select count(*) from t"
    assert app.ok(persistent,[read])[0]["rows"] == [["4"]]
    for role in ("read","write"):
        missing = app.home/"absent"
        app.run(missing,access=role,code=16)
        assert not missing.exists()
        rs = app.run(persistent,["drop table t","update t set v=4 where k=0",read],access=role)
        assert states(rs)==["PERMISSION_DENIED","PERMISSION_DENIED" if role=="read" else None,None]
        assert rs[-1]["rows"] == [["4"]]
    # No fallback, even if a transient file cannot be created.
    app.run(TEMP, temp=app.home/"missing",code=6)
    app.ok(MEMORY,["select 1"],temp=app.home/"missing")
    with held(app,TEMP) as child:
        assert not list(app.scratch.iterdir())
        child.kill()
    assert not list(app.scratch.iterdir())
    print("three modes, parameters, roles, restart, unlink before use OK",flush=True)


def protections(app,kv):
    root = app.home
    foreign = root/"other"
    foreign.mkdir(mode=0o700)
    app.run(foreign,code=36)
    (foreign/"notes").write_bytes(b"foreign")
    before = contents(foreign)
    app.run(foreign,code=36)
    assert contents(foreign)==before
    run([kv],cwd=root)
    store = root/"example.kv"
    before = contents(store)
    app.run(store,code=36)
    assert contents(store)==before
    other = root/"other-app"
    other.mkdir(mode=0o700)
    db = other/"example.kv"
    app.ok(db,group(SETUP))
    original = contents(db)
    run([kv],code=2,cwd=other)
    assert contents(db)==original
    link = root/"alias"
    link.symlink_to(db)
    app.run(link,code=36)
    marker = db/"SQL_FORMAT"
    valid = marker.read_bytes()
    for bad in (b"", valid+b"x", b"NXSQL001"+valid[8:], b"NXSQL003"+valid[8:],
                valid[:8]+bytes(x^255 for x in valid[8:])):
        marker.write_bytes(bad)
        saved = contents(db)
        app.run(db,code=36)
        assert contents(db)==saved
    marker.write_bytes(valid)
    for path in (db, marker, db/"data", db/"data/tree.nxb",db/"data/wal.d/a"):
        mode = path.stat().st_mode & 0o777
        path.chmod(mode|0o040)
        app.run(db,code=36)
        path.chmod(mode)
    hard = root/"hard"
    os.link(marker,hard)
    app.run(db,code=36)
    hard.unlink()
    for part in (marker,db/"data",db/"data/tree.nxb",db/"data/wal.d",db/"data/wal.d/b"):
        saved = part.with_name("real")
        part.rename(saved)
        part.symlink_to(saved)
        app.run(db,code=36)
        part.unlink()
        saved.rename(part)
    (db/"KV_FORMAT").write_bytes(b"NXKV1")
    app.run(db,code=36)
    (db/"KV_FORMAT").unlink()
    assert contents(db)==original
    # Repeated SELECTs must still catch changed files without a row fetch.
    # The out-of-domain range can be resolved from the catalog alone.
    empty = "select count(*) from stock where pk>2147483647"
    point = "select units from stock where pk=8"
    data = db/"data"
    for part in (data/"tree.nxb",next(data.glob("nodes.*")),data/"wal.d",data/"wal.d/a",data/"wal.d/b"):
        with held(app,db,[empty,point],warm=[point,empty]) as child:
            st = part.stat()
            os.utime(part,ns=(st.st_atime_ns,st.st_mtime_ns+2_000_000_000))
            replies = [json.loads(line) for line in release(child).splitlines()[1::2]]
            assert states(replies)==["INTERNAL_ERROR"]*2, (part,replies)
        if part.is_file():
            with held(app,db,[empty,point],warm=[point,empty]) as child:
                saved = part.with_name("prior")
                part.rename(saved)
                part.write_bytes(saved.read_bytes())
                part.chmod(0o600)
                replies = [json.loads(line) for line in release(child).splitlines()[1::2]]
                assert states(replies)==["INTERNAL_ERROR"]*2, (part,replies)
                saved.replace(part)
    assert contents(db)==original
    # Repeated open/close in one host must release cached files and SQL IDs.
    rs = app.ok(db,["@reopen","select count(*) from stock"]*32)
    assert all(r["rows"]==[["3"]] for r in rs)
    assert contents(db)==original
    print("KV/SQL, format, unknown, permissions, links, replacement, 32 same-process reopens OK",flush=True)


def wide_pages(app):
    # Two full pages and a final row, then noncontiguous revisions on both
    # sides of the first boundary. Verify every field after a clean reopen.
    db=app.home/"wide-pages"
    create='create table wide(k integer primary key,'+','.join(f'v{i} integer' for i in range(127))+')'
    data=[[k]+[k*128+j for j in range(127)] for k in range(31)]
    inserts=['insert into wide values '+','.join('('+','.join(map(str,row))+')'
             for row in data[i:i+4]) for i in range(0,len(data),4)]
    app.ok(db,[create,*inserts,'create index last_value on wide(v126)'])
    select='select * from wide'
    assert sorted(app.ok(db,[select])[0]['rows'])==data
    app.ok(db,group([f'update wide set v126=-1 where k={k}' for k in (14,15)]))
    for k in (14,15):
        data[k][-1]=-1
    before=contents(db)
    all_rows,span,hits,point=app.ok(db,[select, select+' where k>=14 and k<=29',
                                       select+' where v126=-1',select+' where k=15'])
    assert sorted(all_rows['rows'])==data and sorted(span['rows'])==data[14:30]
    assert sorted(hits['rows'])==data[14:16] and point['rows']==data[15:16]
    assert contents(db)==before
    print('128 columns, 15/15/1 rows, revised values, range, secondary and point OK',flush=True)


def catalog_pages(app):
    path = app.home/"catalog-pages"
    point = "select units from stock where pk=8"
    rename = "alter table stock rename column units to amount"
    new = "select amount from stock where pk=8"
    change = "update stock set amount=19 where pk=8"
    commands = [*group(SETUP),point,point,"begin",rename,change,new,"rollback",point,
                trial(rename,change,new),point,point,rename,point,new,change,new,"@reopen",new]
    replies = app.run(path,commands)[len(group(SETUP)):]
    assert [s for s in states(replies) if s]==["UNKNOWN_COLUMN"]
    first,again,_,_,_,private,_,restored,preview,original,warm,ddl,bad,renamed,update,latest,reopened = replies
    assert first==again==restored==original==warm and first["rows"]==[[3]]
    assert private["rows"]==preview["results"][-1]["rows"]==[[19]]
    assert preview["outcome"]=="discarded" and bad["error"]["code"]=="UNKNOWN_COLUMN"
    assert renamed["rows"]==[[3]] and renamed["generation"]==ddl["generation"]
    assert latest==reopened and latest["rows"]==[[19]] and latest["generation"]==update["generation"]
    assert [r["generation"]["seq"] for r in (first,ddl,update)]==["1","2","3"]
    # A negative name lookup must not survive CREATE or DROP + recreate.
    read = "select v from item where k=1"
    statements = [read,read,"create table item(k integer primary key,v integer)",
                  "insert into item values(1,7)",read,read,"drop table item",read,
                  "create table item(v integer,k integer primary key)","insert into item values(9,1)",read,read]
    replies = app.run(path,statements)
    assert states(replies)==["UNKNOWN_TABLE"]*2+[None]*5+["UNKNOWN_TABLE"]+[None]*4
    assert [replies[i]["rows"] for i in (4,5,10,11)]==[[[7]],[[7]],[[9]],[[9]]]
    # More than one object page and more table lookups than retained entries.
    indexes = [f"create index extra{i} on item(v)" for i in range(15)]
    tables = [f"create table more{i}(k integer primary key)" for i in range(6)]
    reads = [f"select k from more{i} where k=0" for i in range(6)]
    repeated = app.ok(path,[*indexes,*tables,read,read,*reads,read,*reads,read])[-16:]
    assert all(r["rows"]==([[9]] if i in (0,1,8,15) else []) for i,r in enumerate(repeated))
    print("catalog generation, pending DDL, rollback, preview, object pages, name reuse and reopen OK",flush=True)


def interruptions(app):
    # Only the empty, tagged temporary file may survive the pre-unlink stop.
    app.run(TEMP,stop="temporary-named",code=-signal.SIGKILL)
    abandoned, = app.scratch.iterdir()
    assert abandoned.stat().st_size==0
    app.ok(TEMP,["@tables"])
    assert not list(app.scratch.iterdir())
    for point in ("init-data","init-marker"):
        path = app.home/point
        app.run(path,stop=point,code=-signal.SIGKILL)
        assert not (path/"SQL_FORMAT").exists()
        saved = contents(path)
        app.run(path,code=36)
        assert contents(path)==saved
    for path in (TEMP,MEMORY):
        rs = app.run(path,["create table t(k integer primary key)", "begin",
                           "insert into t values (1),(2)", "@fault","commit","rollback","select * from t"])
        assert rs[3]["error"]["code"]=="INTERNAL_ERROR" and rs[3]["outcome"]=="not_committed"
        assert rs[-1]["rows"]==[] and rs[-1]["generation"]==rs[0]["generation"]
    print("interrupted init, abandoned temporary file, memory and temporary rollback OK",flush=True)


def switches(server,app):
    for creator in ("embedded","server"):
        with private_db(server) as db:
            if creator=="embedded":
                app.ok(db.path,group(SETUP))
            else:
                db.init()
                server_group(db,SETUP)
            token = audit(db.path,False)
            if creator=="embedded":
                verify_server(db,False,token)
                committed = server_group(db,CHANGE)
                read_back = verify_app(app,db,True,token)
                assert read_back==verify_server(db,True,token)
            else:
                verify_app(app,db,False,token)
                committed = app.ok(db.path,group(CHANGE))[-1]
                read_back = verify_server(db,True,token)
                assert read_back==verify_app(app,db,True,token)
            assert committed["generation"]==dict(token=str(token),seq="2")
            # Failed and unfinished transactions must not cross the boundary.
            rs = app.run(db.path,["begin","delete from stock","insert into stock values(4,-1,1)",
                                   "commit","rollback","begin","delete from stock"])
            assert states(rs)[2:4]==["CHECK_FAILED","TRANSACTION_ABORTED"]
            assert read_back==verify_server(db,True,token)
            with db.serve():
                db.cli("delete from base where k=1",ADMIN,1)
                db.cli("insert into stock values(5,3,1)",ADMIN,1)
            assert read_back==verify_app(app,db,True,token)
    print(server.parent.name,"both creators, shared token, exact catalog, rows, indexes and rollback OK",flush=True)


def locks(server,app):
    with private_db(server) as db:
        app.ok(db.path,group(SETUP))
        before = contents(db.path)
        with held(app,db.path) as child:
            assert run([*db.args,"serve"], READ,1).stderr==b"BUSY\n"
            app.run(db.path,code=8)
            assert contents(db.path)==before
            release(child)
        with db.serve():
            app.run(db.path,code=8)
        fd = os.open(db.path/"data",os.O_RDONLY|os.O_DIRECTORY)
        try:
            fcntl.flock(fd,fcntl.LOCK_EX)
            app.run(db.path,code=8)
        finally:
            os.close(fd)
        assert contents(db.path)==before
        with held(app,db.path) as child:
            child.kill()
        verify_server(db,False,audit(db.path,False))
    print(server.parent.name,"mutual exclusion, competing process, lock release on kill OK",flush=True)


def unknown(server,app,*,current):
    with private_db(server) as db:
        db.init()
        server_group(db,SETUP)
        token = audit(db.path,False)
        before = contents(db.path)
        rs = app.run(db.path,["begin",*CHANGE,"@expire-log","commit","rollback"])
        assert rs[-2]["error"]["code"]=="TRANSACTION_TIMEOUT"
        assert rs[-2]["outcome"]=="not_committed" and rs[-1]["tx"]=="idle"
        assert contents(db.path)==before
        verify_server(db,False,token)
    for point in ("fault","reject-head"):
        with private_db(server) as db:
            db.init()
            server_group(db,SETUP)
            token = audit(db.path,False)
            cmds = ["begin", *CHANGE]
            if point=="fault":
                cmds.append("@fault")
            # Never resubmit the affected statement. Even unrelated work is
            # refused until the poisoned mount is closed and reopened.
            rs = app.run(db.path,cmds+["commit","select 1","drop table base","rollback"],
                         stop=point)
            assert all(r["ok"] for r in rs[:-4])
            assert states(rs[-4:])==["OUTCOME_UNKNOWN"]*4, rs[-4:]
            pending(db.path,"wal-sync")
            # Only current readers recognize foreign WAL before trimming.
            # A legacy server may open the store after a clean close only.
            if current:
                old = contents(db.path)
                run([*db.args,"serve"],READ,1)
                assert contents(db.path)==old
            verify_app(app,db,True,token)
            verify_server(db,True,token)
    print(server.parent.name,"lost sync confirmation and head publication, poisoned ID, no retry OK",flush=True)


def main(sdk,servers,reference=None):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        base = Path(tmp)
        kv, exe = base/"kv", base/"probe"
        build(sdk,ROOT/"examples/embedded",kv)
        build(sdk,ROOT/"tests/embedded_sql",exe,sql=True)
        app = App(exe,base)
        modes(app)
        protections(app,kv)
        wide_pages(app)
        catalog_pages(app)
        originals = [] if not reference else [reference/"out"/profile/"naxus-dbms" for profile in ("debug","release")]
        for server in [*servers,*originals]:
            print("server",server,flush=True)
            switches(server,app)
            locks(server,app)
        build(sdk,ROOT/"tests/embedded_sql",exe,sql=True,stops=True,faults=True)
        interruptions(app)
        if servers or originals:
            build_server(sdk,base/"faults",faults=True)
        for server in [*servers,*originals]:
            candidate=base/"faults"/server.parent.name/"naxus-dbms"
            if server in servers:
                latest(candidate)
                bounded(candidate,app)
                explicit_batch(candidate,server,app)
                interrupted(candidate,server,app)
            tag=b"NWR5" if server in originals else b"NWS6"
            print("recovery",server,flush=True)
            unknown(server,app,current=server in servers)
            continued(server,app)
            corrupt(server,app,current=server in servers)
            binaries = reference if server in originals else base
            faults = binaries/"faults"/server.parent.name/"naxus-dbms"
            recover(server,faults,app,tag)
            interrupted_redo(server,faults,app,tag)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("servers",nargs="*",type=Path)
    parser.add_argument("--reference",type=Path,help="unmodified server with out/ and faults/ builds")
    args = parser.parse_args()
    main(args.sdk,[p.resolve() for p in args.servers],args.reference.resolve() if args.reference else None)
