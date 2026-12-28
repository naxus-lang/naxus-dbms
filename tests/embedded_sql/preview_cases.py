"""Exercise the in-process preview API through an independent Naxus caller."""
import json
import subprocess as sp

from tests.embedded_sql.sessions import states
from tests.embedded_sql.storage_fixture import (
    SETUP, CHANGE, group, state_commands, check_state)
from tests.recovery.sql_schema import model
from tests.server.check_sql_preview import delta, EDIT, LOOK


def trial(*steps, kind="P"):
    return f"@{kind} " + "\x1e".join(steps)


def discarded(r, generation, error=None):
    assert r["ok"] == (error is None) and r["mode"]=="preview", r
    assert r["generation"]==generation and r["tx"]=="idle" and r["outcome"]=="discarded", r
    if error:
        assert r["error"]["code"]==error, r
        assert not {"results","diff","details"}.intersection(r)
    else:
        for i,step in enumerate(r["results"],1):
            assert step["ok"] and step["statement"]==i and not {"tx","outcome","generation"}.intersection(step)
    return r


def cases(app, path, faults):
    steps = [*CHANGE, "explain select pk from stock where amount=3",
             "select * from stock where amount=3",
             "select b.k,count(*) from base b join stock s on b.k=s.pid group by b.k"]
    assert len(steps)<=64
    good = [trial(*steps), trial(EDIT, "update stock set units=2 where pk=-1",
                                "insert into base values(3)", "delete from base where k=3"),
            trial("update stock set units=$1 where pk=-1 returning *",
                  "update stock set units=$2 where pk=8", "select $1,$2",kind="Q"),
            trial("create table t(k integer primary key)", "insert into t values(42)",
                  "select * from t", "drop table t")]
    failures = [(trial(EDIT, "insert into base values(1)", LOOK),"DUPLICATE_KEY"),
                (trial(*CHANGE,"insert into stock values(30,6,77)"),"FOREIGN_KEY"),
                (trial(*CHANGE,"update stock set amount=-4 where pk=10"),"CHECK_FAILED"),
                (trial(EDIT,"select 1 / 0"),"DIVISION_BY_ZERO"),
                (trial(EDIT,"select * from missing"),"UNKNOWN_TABLE"),
                (trial(EDIT,"select $1",kind="Q"),"INVALID_INPUT"),
                (trial(EDIT,"select $3",kind="Q"),"INVALID_INPUT"),
                (trial("select $1",kind="V"),"NUMERIC_OUT_OF_RANGE"),
                (trial(EDIT,"select 1"+" "*8192),"LIMIT_EXCEEDED")]
    failures.extend((trial(EDIT,"/* 保護 */ "+cmd),"UNSUPPORTED")
                    for cmd in ("BEGIN","cOmMiT;","rollback"))
    if faults:
        failures.extend((trial(*steps,kind=k),"CANCELLED") for k in "CDAF")
        failures.append((trial(EDIT,LOOK,kind="T"),"TRANSACTION_TIMEOUT"))
    invalid = [trial(),trial(*(["select 1"]*65)),*(trial(EDIT,kind=k) for k in "JKIB")]
    access = ["@write",trial(EDIT),trial(EDIT,"drop table retired"),"@read",
              trial(LOOK),trial(EDIT),trial("drop table stock")]
    setup = group(SETUP)
    cmds = [*setup,*good,*(c for c,_ in failures),*invalid,*access,*state_commands(False)]
    rs = app.run(path,cmds)
    generation = rs[len(setup)-1]["generation"]
    success, zero, bound, transient = rs[len(setup):len(setup)+len(good)]
    for r in (success,zero,bound,transient):
        discarded(r,generation)
    assert success["diff"]==delta(model(False),model(True))
    assert success["details"]["changedCells"]==12
    assert success["results"][-3]["plan"]["queries"][0]["sources"][0]["node"]=="IndexLookup"
    assert success["results"][-2]["rows"]==[[-1,3,1]]
    assert sorted(success["results"][-1]["rows"])==[[1,"2"],[2,"1"]]
    assert zero["diff"]==delta({},{}) and zero["details"]["changedCells"]==0
    assert bound["results"][0]["rows"]==[[-1,9]] and bound["results"][2]["rows"]==[[9,None]]
    assert [(x["columns"][0]["before"],x["columns"][0]["after"],x["columns"][0]["statement"])
            for x in bound["details"]["rows"]["items"]]==[(2,9,1),(3,None,2)]
    assert transient["results"][2]["rows"]==[[42]] and not transient["details"]["schema"]["count"]
    rest = rs[len(setup)+len(good):]
    for r,(_,error) in zip(rest,failures):
        discarded(r,generation,error)
    assert rest[0]["error"]["statement"]==2
    assert states(rest[len(failures):][:len(invalid)])==[
        "INVALID_INPUT","LIMIT_EXCEEDED","INVALID_INPUT","INVALID_INPUT","INVALID_HANDLE","BUSY"]
    rights = rest[len(failures)+len(invalid):][:len(access)]
    assert states(rights)==[None,None,"PERMISSION_DENIED",None,None,"PERMISSION_DENIED","PERMISSION_DENIED"]
    check_state(rest[-6:],False,generation["token"])
    assert not list(app.scratch.iterdir())
    print("preview",str(path).split("/")[-1],len(failures),"discard paths, SQL, net changes, rights OK",flush=True)


def transactions(app,path):
    commands = [*group(SETUP),"begin",EDIT,trial("delete from stock"),LOOK,"commit",
                "begin","insert into base values(1)",trial(LOOK),"rollback",trial(EDIT),LOOK]
    before,rejected,local,commit,_,failed,aborted,_,after,current = app.run(path,commands)[-10:]
    assert before["outcome"]=="pending" and rejected["tx"]=="active"
    assert states([rejected,failed,aborted])==["TRANSACTION_ACTIVE","DUPLICATE_KEY","TRANSACTION_ABORTED"]
    assert aborted["tx"]=="failed" and commit["outcome"]=="committed"
    assert commit["generation"]["seq"]=="2" and local["rows"]==current["rows"]
    assert sorted(current["rows"])==[[-1,7],[0,None],[8,3]]
    discarded(after,commit["generation"])


def limits(app,path):
    setup = ["create table t(k integer primary key,v integer)"]
    inserts = ["insert into t values "+",".join(f"({k},0)" for k in range(i,i+500))
               for i in range(0,5500,500)]
    read = "select count(*),sum(v) from t"
    first = trial(*(["select 1"]*64))
    overflow = trial(*[f"create table t{i}(x integer primary key)" for i in range(24)])
    text = "select 1"
    inputs = [trial(text+" "*(8192-len(text))),first,overflow,trial(*inserts)]
    one = "update t set v=1 where k=0"
    fetch = "select * from t"
    commands = [*setup,*inputs,*inserts[:8],trial("update t set v=3"),
                trial("update t set v=2147483647 returning *"),trial(one,fetch,fetch,fetch),
                trial(one,read,kind="S"),read,one,read]
    r = app.run(path,commands)
    assert states(r[1:5])==[None,None,"LIMIT_EXCEEDED","LIMIT_EXCEEDED"], states(r)
    assert len(r[2]["results"])==64 and r[3]["error"]["statement"]<64
    full, too_big, combined, cancel, base, real, final = r[-7:]
    g=base["generation"]
    discarded(full,g)
    rows=full["details"]["rows"]
    assert full["details"]["changedCells"]==rows["count"]==4000
    assert 0<len(rows["items"])<4000 and len(rows["items"])+rows["omitted"]==4000
    discarded(too_big,g,"LIMIT_EXCEEDED")
    discarded(combined,g,"LIMIT_EXCEEDED")
    assert combined["error"]["statement"]>2
    discarded(cancel,g,"CANCELLED")
    assert base["rows"]==[["4000","0"]] and final["rows"]==[["4000","1"]]
    assert real["outcome"]=="committed" and int(final["generation"]["seq"])==int(g["seq"])+1


def scale(app,path):
    # Count actual requests to the tree, after opening and outside setup.
    # No instrumented API is part of the production library.
    setup = ["create table t(k integer primary key,v integer)"]
    calls = [trial("select 1",kind="M"),trial("update t set v=7 where k=0",kind="M")]
    commands=[]
    previous=0
    for size in (1,512,8192):
        commands.extend(f"insert into t values "+",".join(f"({k},0)" for k in range(i,min(i+500,size)))
                        for i in range(previous,size,500))
        commands.extend(calls)
        previous=size
    p=sp.run(**app.command(path,setup+commands),input=b"",timeout=45)
    assert p.returncode==0 and all(json.loads(raw)["ok"] for raw in p.stdout.splitlines()[1::2]),p.stderr
    metrics = [tuple(map(int,row.split())) for row in p.stderr.splitlines()]
    assert len(metrics)==6 and metrics[:2]==metrics[2:4]==metrics[4:], metrics
    assert metrics[0][1:]==(0,0) and metrics[1][1]==1 and sum(metrics[1])<20,metrics
    print("1/512/8192 rows, pages (execute, diff, details), select 1 / point update",metrics[:2],flush=True)
