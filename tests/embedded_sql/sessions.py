"""Independent expected records, transaction states, roles and typed values."""
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image
from tests.integration.check_bulk import pack
from tests.recovery.sql_schema import SETUP, CHANGE, model
from tests.server.sql_fixture import ADMIN, WRITE, READ, Database, request, send

# Use a fresh DB per script. The changed schema is visible during the first
# transaction but only the second attempt advances the generation.
STATE = ["@tables", "@indexes", "@d stock", "select * from stock"]
SCHEMA = [
    "begin", *SETUP, "commit",
    "begin", *CHANGE, *STATE, "rollback", *STATE,
    "begin", *CHANGE, "commit", *STATE,
    "@s stock", "explain select pk from stock where amount=3",
    "select pk from stock where amount=3",
    "begin", "update stock set amount=7 where pk=-1 returning *",
    "insert into stock values(12,7,1)", "commit", "rollback",
    "delete from base where k=1", "update stock set amount=-1",
    "begin", "begin", "select * from stock", "rollback",
    "commit", "rollback", *STATE,
]
ROLES = [
    "create table t(k integer primary key,v integer)",
    "@write", "create index x on t(v)", "drop table missing",
    "alter table t add column x integer",
    "begin", "insert into t values(1,2)", "update t set v=5 returning *", "commit",
    "begin", "delete from t returning k", "rollback",
    "@read", "@d t", "@indexes", "explain select * from t",
    "begin", "select * from t", "commit",
    "begin", "update absent set v=1", "delete from t", "rollback",
    "insert into t values(2,0)", "drop table t", "select * from t",
]
# Hand-written literal counterparts keep the server protocol unchanged.
VALUES = [
    ("create table t(k integer primary key,v integer)", None),
    ("begin", None),
    ("@b insert into t values ($1,$2),($2,$1) returning *",
     "insert into t values (-2147483648,2147483647),(2147483647,-2147483648) returning *"),
    ("@p insert into t values ($1,$2),(0,$3) returning *",
     "insert into t values (-1,4),(0,null) returning *"),
    ("@v update t set v=v+$2 where k=$1 returning k,v", "update t set v=v+4 where k=-1 returning k,v"),
    ("@p select $2,$1,$2,$3,$3+1, $3 is null /* $5 */ -- $4", "select 4,-1,4,null,null+1,null is null"),
    ("@i select $1+$1 as total", "select 2+2 as total"),
    ("@b select $2,$1 from t where k=$1", "select 2147483647,-2147483648 from t where k=-2147483648"),
    ("@i explain select k from t where k=$1", "explain select k from t where k=2"),
    ("@n select k from t where k=$1", "select k from t where k=null"),
    ("@n update t set v=$1 where k=-1 returning *", "update t set v=null where k=-1 returning *"),
    ("@i select sum(v) from t where k in (select k from t where k<$1)",
     "select sum(v) from t where k in (select k from t where k<2)"),
    ("@i insert into t values ($1,1)", "insert into t values (2,1)"),
    ("@i delete from t where k=$1 returning *", "delete from t where k=2 returning *"),
    ("@v select k from t where $1<=k and k<$2", "select k from t where -1<=k and k<4"),
    ("@n select k from t where k>=$1", "select k from t where k>=null"),
    ("@b select count(*) from t where k>$2 and k>=$1",
     "select count(*) from t where k>2147483647 and k>=-2147483648"),
    ("commit", None), ("select * from t", None),
]
CREATE = "create table demo(k integer primary key, v integer)"
INVALID = [
    "select $1", "@i select 42", "@i select $2", "@i select $01", "@i select $0",
    "@i select $1x", "@i select $ 1", "@i select $9999999999999999999999",
    "@i select 1 /* $1 */", "@i select 1 -- $1", "@i select '$1'", '@i select "$1"',
    "@i create table n(k integer primary key, v integer default $1)",
    "@i select$1", "@z demo", "@f demo", "@i begin", "@d demo; drop table demo", "@d  demo", "@d demo ",
    "@i insert into demo values(1,1)", "@p insert into demo values($1,$3)",
    "@p insert into demo values($1,$2)", "@x select $1",
    "@h insert into demo values(1,$1)", "@l insert into demo values(1,$1)",
]
INVALID_CODES = ["INVALID_INPUT"]*(len(INVALID)-3) + ["LIMIT_EXCEEDED"] + ["NUMERIC_OUT_OF_RANGE"]*2


def states(replies):
    return [r.get("error", {}).get("code") for r in replies]


def verify_schema(rows, pages, ranges):
    errors = [x for x in states(rows) if x]
    assert errors == ["DUPLICATE_KEY", "TRANSACTION_ABORTED", "FOREIGN_KEY", "CHECK_FAILED",
                      "TRANSACTION_ACTIVE", "TRANSACTION_ABORTED", "NO_TRANSACTION", "NO_TRANSACTION"], errors
    commits = [r for r in rows if r.get("command") == "COMMIT"]
    assert [r["generation"]["seq"] for r in commits] == ["1","2"]
    assert all(r["outcome"] == "committed" for r in commits)
    descriptions = [r["metadata"] for r in rows if "columns" in r.get("metadata", {})]
    partial = rows[SCHEMA.index("@s stock")]["metadata"]
    assert partial == {k:v for k,v in descriptions[0].items() if k not in ("columns","dependencies")}
    assert len(descriptions) == 4 and descriptions[0] == descriptions[2] == descriptions[3]
    assert descriptions[1] != descriptions[0]
    assert sorted(rows[-1]["rows"]) == [[-1,3,1],[0,None,1],[10,2,2],[11,None,None]]
    assert rows[-1]["generation"] == commits[-1]["generation"]
    assert next(r["plan"] for r in rows if "plan" in r)["queries"][0]["sources"][0]["node"] == "IndexLookup"
    records = model(True)
    for (lo,hi), page in zip(ranges,pages,strict=True):
        assert pack((k,v) for k,v in sorted(records.items()) if lo<=k<=hi) == page


def limits(run):
    bad = run([CREATE, "insert into demo values(0,0)", *INVALID, "select * from demo"])
    assert states(bad[2:-1]) == INVALID_CODES, list(zip(INVALID, states(bad[2:-1])))
    assert bad[-1]["rows"] == [[0,0]] and bad[-1]["generation"] == bad[1]["generation"]
    checks = run([CREATE, "insert into demo values(0,0)",
                  "@n update demo set v=1 where k=$1", "@n delete from demo where k=$1 returning *",
                  "@n insert into demo values($1,1)", "@i select * from $1",
                  "@i update demo set $1=4", "@i select 1 as $1", "@i select 1 /*",
                  "begin", "delete from demo", "@i commit", "commit", "rollback", "select * from demo"])
    assert all(r["affected"] == 0 and r["outcome"] == "unchanged" for r in checks[2:4])
    assert states(checks)[4] == "NOT_NULL" and all(states(checks)[5:9])
    assert checks[10]["outcome"] == "pending" and checks[11]["tx"] == "failed"
    assert states(checks)[11:] == ["INVALID_INPUT","TRANSACTION_ABORTED",None,None]
    assert checks[-1]["rows"] == [[0,0]] and checks[-1]["generation"] == checks[1]["generation"]
    # The 65th operation must lose the whole pending group, including the first 64.
    ops = [f"insert into demo values({i},1)" for i in range(65)]
    batch = run([CREATE, "begin", *ops, "commit", "rollback", "select * from demo",
                 "begin", *ops[:64], "commit", "select count(*) from demo"])
    assert all(r["outcome"] == "pending" for r in batch[2:66])
    assert states(batch)[66:70] == ["LIMIT_EXCEEDED","TRANSACTION_ABORTED",None,None]
    assert batch[69]["rows"] == [] and batch[69]["generation"] == batch[0]["generation"]
    assert batch[-1]["rows"] == [["64"]] and batch[-1]["generation"]["seq"] == "2"
    # Each batch stores 500 pairs in one operation. Exceed the byte
    # budget independently of the operation count and the SQL text limit.
    inserts = ["insert into demo values "+",".join(f"({k},0)" for k in range(n,n+500))
               for n in range(0,5500,500)]
    large = run([CREATE, "begin", *inserts, "commit", "rollback", "select count(*) from demo"])
    assert all(r.get("outcome") == "pending" for r in large[2:12]), large
    assert states(large)[12:] == ["LIMIT_EXCEEDED","TRANSACTION_ABORTED",None,None]
    assert large[-1]["rows"] == [["0"]] and large[-1]["generation"] == large[0]["generation"]
    # A large RETURNING result must fail before publishing any updated row.
    projected = run([CREATE, *inserts[:8], "update demo set v=2147483647 returning *",
                     "select count(*),sum(v) from demo"])
    assert states(projected)[-2:] == ["LIMIT_EXCEEDED",None], states(projected)
    assert projected[-2]["outcome"] == "not_committed"
    assert projected[-1]["rows"] == [["4000","0"]]
    assert projected[-1]["generation"] == projected[-3]["generation"]
    full = "@m insert into many values "+",".join(f"(${i})" for i in range(1,1025))
    many = run(["create table many(k integer primary key)", full, "select count(*),sum(k) from many"])
    assert many[1].get("affected") == 1024 and many[2]["rows"] == [["1024","523776"]], many


def standalone(consume, app, home, faults, ranges):
    def run(commands, pages=None):
        return consume(app,home,commands,faults,pages)

    pages = []
    schema = run(SCHEMA,pages)
    verify_schema(schema,pages,ranges)
    roles = run(ROLES)
    assert [x for x in states(roles) if x] == ["PERMISSION_DENIED"]*4 + ["TRANSACTION_ABORTED"] + ["PERMISSION_DENIED"]*2
    assert roles[-1]["rows"] == [[1,5]]
    assert [r["outcome"] for r in roles if r.get("command") == "COMMIT"] == ["committed","unchanged"]
    values = run([cmd for cmd,_ in VALUES])
    assert all(r["ok"] for r in values), [(cmd,r) for (cmd,_),r in zip(VALUES,values) if not r["ok"]]
    assert values[4]["rows"] == [[-1,8]] and values[5]["rows"] == [[4,-1,4,None,None,True]]
    assert values[7]["rows"] == [[2147483647,-2147483648]]
    assert values[9]["rows"] == [] and values[10]["rows"] == [[-1,None]]
    assert sorted(values[-5]["rows"]) == [[-1],[0]]
    assert values[-4]["rows"] == [] and values[-3]["rows"] == [["0"]]
    assert values[-1]["generation"]["seq"] == "2" and len(values[-1]["rows"]) == 4
    limits(run)
    print("transactions, 23 logical records, roles, typed parameters, 64/65 and 1024/1025 OK, faults",faults)
    return schema,roles,values


def compare(server, result, normalized):
    scripts = [SCHEMA, ROLES, [sql or cmd for cmd,sql in VALUES]]
    for commands, actual in zip(scripts,result,strict=True):
        with TemporaryDirectory() as tmp:
            db = Database(server, Path(tmp)/"db")
            db.init()
            with db.serve(), ExitStack() as sessions:
                f = sessions.enter_context(db.api(ADMIN))
                for cmd, other in zip(commands,actual,strict=True):
                    if cmd in ("@write","@read"):
                        f = sessions.enter_context(db.api(WRITE if cmd=="@write" else READ))
                    if cmd.startswith("@"):
                        req = dict(v=5, id="meta", op="inspect")
                        if cmd.startswith(("@d ", "@s ")):
                            req["table"] = cmd[3:]
                        if cmd.startswith("@s "):
                            req["include"] = ["constraints","indexes"]
                        if cmd=="@indexes":
                            req["include"] = ["indexes"]
                    else:
                        req = request(cmd,5)
                    expected = send(f,req)
                    assert normalized(expected) == normalized(other), (cmd,expected,other)
                if commands is scripts[-1]:
                    # The wire API did not gain any implicit parameter channel.
                    for text in ("select $1", "insert into t values(100,$1)"):
                        rejected = send(f,request(text,5))
                        assert not rejected["ok"] and not rejected["error"]["retryable"]
                    unchanged = send(f,request("select * from t",5))
                    assert normalized(unchanged) == normalized(actual[-1])
            if commands is SCHEMA:
                assert image(db.path/"data")[-1] == model(True)
    print(server.parent.name, sum(map(len,scripts)), "v5 session replies, 23 schema and index records OK")
