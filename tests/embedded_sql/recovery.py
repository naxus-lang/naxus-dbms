"""Crash at actual publication boundaries. Never retry a lost commit."""
import json
import os
import signal

from tests.embedded_sql.storage_fixture import (
    SETUP, CHANGE, audit, group, private_db, server_group, verify_server, verify_app)
from tests.server.sql_fixture import ADMIN, READ, Database, run

POINTS = ("tx-staged", "wal-half", "wal-sync", "wal-written", "wal-data", "head",
          "ready", "renamed", "published", "wal-reset", "reply-before")


def pending(path, point, tag=b"NWE6"):
    logs = [(path/"data/wal.d"/name).read_bytes() for name in ("a","b")]
    records = [b for b in logs if b]
    if point in ("tx-staged","wal-reset","reply-before","reply-part"):
        assert not records, point
        return
    assert len(records)==1 and records[0][:4]==tag
    data = records[0]
    assert int.from_bytes(data[4:8],"big") in (10,11)
    size = int.from_bytes(data[32:36],"big")
    assert len(data)==48+(size//2 if point=="wal-half" else size)


def server_stop(db, point):
    script = db.path.parent/"tx.sql"
    script.write_text(";\n".join(CHANGE))
    args = [*db.args,"--json","--single-transaction","-f",script]
    with db.serve(NX_BULK_KILL=point):
        p = run(args, ADMIN, 1 if point=="tx-staged" else 2)
        rs = [json.loads(line) for line in p.stdout.splitlines()]
        assert len(rs)==len(CHANGE)+2 and all(r["ok"] for r in rs[:-1])
        error = "INTERNAL_ERROR" if point=="tx-staged" else "OUTCOME_UNKNOWN"
        assert rs[-1]["error"] == dict(code=error,retryable=False)
        assert rs[-1]["confirmedCommits"]==0


def recover(server, fault_server, app, tag):
    for source in ("embedded","server"):
        points = POINTS if source=="embedded" else (*POINTS,"reply-part")
        for point in points:
            with private_db(server) as db:
                if source=="embedded":
                    db.init()
                    server_group(db,SETUP)
                else:
                    app.ok(db.path,group(SETUP))
                token = audit(db.path,False)
                if source=="embedded":
                    app.run(db.path,group(CHANGE),stop=point,code=-signal.SIGKILL)
                else:
                    server_stop(Database(fault_server,db.path),point)
                pending(db.path,point,b"NWE6" if source=="embedded" else tag)
                new = point not in ("tx-staged","wal-half")
                # Reopen twice with the original writer, then switch cleanly.
                if source=="server":
                    first = verify_server(db,new,token)
                    assert verify_server(db,new,token)==first==verify_app(app,db,new,token)
                else:
                    first = verify_app(app,db,new,token)
                    assert verify_app(app,db,new,token)==first==verify_server(db,new,token)
        print(server.parent.name,source,len(points),"stops, same-mode recovery, restart and full records OK",flush=True)


def continued(server, app):
    # Stay mounted past the KV epoch threshold. A reader unable to follow
    # KV continuations must still replay the last group from the current head.
    with private_db(server) as db:
        setup = ["create table tall(k integer primary key, n integer)",
                 "insert into tall values "+",".join(f"({k},0)" for k in range(300)),
                 "create index by_n on tall(n)"]
        changes = [f"update tall set n=n+1 where k={k}" for k in range(130)]
        rs = app.run(db.path,[*group(setup),*changes,"@fault","update tall set n=2 where k=250"])
        assert all(r["ok"] for r in rs[:-1]) and rs[-1]["error"]["code"]=="OUTCOME_UNKNOWN"
        token = rs[0]["generation"]["token"]
        assert rs[-2]["generation"] == dict(token=token,seq="131")
        pending(db.path,"wal-sync")
        sql = "select count(*),sum(n) from tall"
        assert app.ok(db.path,[sql])[0]["rows"]==[["300","132"]]
        with db.serve():
            reply = db.cli(sql)
            assert reply["generation"]==dict(token=token,seq="132") and reply["rows"]==[["300","132"]]
            assert db.cli("select k from tall where n=2")["rows"]==[[250]]
            db.cli("update tall set n=5 where k=250",ADMIN)
        reply, seek = app.ok(db.path,[sql,"select k from tall where n=5"])
        assert reply["generation"]==dict(token=token,seq="133") and reply["rows"]==[["300","135"]]
        assert seek["rows"]==[[250]]
    print(server.parent.name,"130 mounted commits, interrupted NWE6, indexed update and return OK",flush=True)


def corrupt(server,app,*,current):
    from tests.server.check_sql_tables import contents

    with private_db(server) as db:
        app.ok(db.path,group(SETUP))
        token = audit(db.path,False)
        app.run(db.path,group(CHANGE),stop="wal-sync",code=-signal.SIGKILL)
        wal, = [p for p in (db.path/"data/wal.d").iterdir() if p.stat().st_size]
        good = wal.read_bytes()
        for damaged in (good[:-1]+bytes([good[-1]^1]), b"NXK6"+good[4:]):
            wal.write_bytes(damaged)
            old = contents(db.path)
            app.run(db.path,code=6)
            assert contents(db.path)==old
            if current:
                run([*db.args,"serve"],READ,1)
                assert contents(db.path)==old
        wal.write_bytes(good)
        verify_app(app,db,True,token)
        verify_server(db,True,token)
    print(server.parent.name,"damaged complete WAL refused and retained OK",flush=True)


def interrupted_redo(server, fault_server, app, tag):
    # A second interruption during redo must not double-apply any group.
    with private_db(server) as db:
        db.init()
        server_group(db,SETUP)
        token = audit(db.path,False)
        server_stop(Database(fault_server,db.path),"wal-sync")
        p = run([fault_server,"-d",db.path,"serve"],READ,1,env={**os.environ,"NX_BULK_KILL":"head"})
        assert b"STORAGE_ERROR" in p.stderr, p.stderr
        pending(db.path,"head",tag)
        verify_server(db,True,token)
        verify_app(app,db,True,token)
    with private_db(server) as db:
        app.ok(db.path,group(SETUP))
        token = audit(db.path,False)
        app.run(db.path,group(CHANGE),stop="wal-sync",code=-signal.SIGKILL)
        app.run(db.path,stop="renamed",code=-signal.SIGKILL)
        pending(db.path,"renamed")
        verify_app(app,db,True,token)
        verify_server(db,True,token)
    print(server.parent.name,"second interruption during same-mode redo OK",flush=True)
