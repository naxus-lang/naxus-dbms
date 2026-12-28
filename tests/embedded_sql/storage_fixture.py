"""The independent app and server take turns on the very same private root."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image
from tests.embedded_sql.sessions import STATE
from tests.recovery.sql_schema import SETUP, CHANGE, model
from tests.server.sql_fixture import ADMIN, Database, request, send
from tools.build.embedded import ROOT

MEMORY, TEMP = ":memory:", ":temporary:"


class App:
    def __init__(self, exe, home):
        self.exe = exe.resolve()
        self.home = home.resolve()
        self.scratch = self.home/"tmp"
        self.scratch.mkdir(mode=0o700)
        (self.home/"source").write_bytes(b"original")

    def command(self, path, commands=(), access="admin", stop="", temp=None):
        location = path if path in (MEMORY, TEMP) else Path(path).absolute()
        return dict(args=[self.exe, "@store", location, access, *commands],
                    cwd=self.home, stdout=sp.PIPE, stderr=sp.PIPE,
                    env=dict(os.environ, TMPDIR=str(temp or self.scratch), TEST_SQL_STOP=stop))

    def run(self, path, commands=(), access="admin", stop="", code=0, temp=None):
        p = sp.run(**self.command(path, commands, access, stop, temp), input=b"", timeout=30)
        assert p.returncode == code and not p.stderr, (path, stop, code, p.returncode, p.stderr, p.stdout[-300:])
        assert (self.home/"source").read_bytes() == b"original"
        if code:
            return []
        lines = p.stdout.splitlines()
        expected = [c for c in commands if c not in ("@fault", "@expire-log", "@reopen")]
        assert len(lines) == 2*len(expected), (commands, lines[-4:])
        replies = []
        for cmd, number, raw in zip(expected,lines[::2],lines[1::2],strict=True):
            r = json.loads(raw)
            assert r["v"] == 5 and r["ok"] == (int(number) == 0), (cmd,number,r)
            if not r["ok"]:
                assert not r["error"]["retryable"] and not {"rows","columns","plan"}.intersection(r)
                if r["error"]["code"] == "OUTCOME_UNKNOWN":
                    assert int(number) == 9 and r["outcome"] == "unknown" and "tx" not in r
            replies.append(r)
        return replies

    def ok(self, path, commands, **options):
        replies = self.run(path, commands, **options)
        assert all(r["ok"] for r in replies), [(c,r) for c,r in zip(commands,replies) if not r["ok"]][:2]
        return replies


@contextmanager
def private_db(server):
    # Keep the UNIX socket path short even in a deeply nested worktree.
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        path = Path(os.path.relpath(tmp))/"db"
        yield Database(server.resolve(),path)


def group(statements):
    return ["begin", *statements, "commit"]


def server_group(db, statements):
    with db.serve(), db.api(ADMIN) as f:
        replies = [send(f,request(c,5)) for c in group(statements)]
        assert all(r["ok"] for r in replies), replies
        return replies[-1]


def audit(path, new, token=None):
    marker = (path/"SQL_FORMAT").read_bytes()
    assert len(marker)==16 and marker[:8]==b"NXSQL002" and not (path/"KV_FORMAT").exists()
    identity, seq, _, records = image(path/"data")
    assert identity == int.from_bytes(marker[8:],"big") and seq == 1+new
    if token is not None:
        assert identity == token
    assert records == model(new)
    return identity


def state_commands(new):
    col = "amount" if new else "units"
    return [*STATE, f"explain select pk from stock where {col}=3",
            f"select pk from stock where {col}=3"]


def check_state(replies, new, token):
    gen = {"token":str(token),"seq":str(1+new)}
    assert all(r["ok"] and r["tx"]=="idle" and r["generation"]==gen for r in replies), replies
    tables, indexes, desc, stock, plan, query = replies
    expected_tables = [[1,"base"],[2,"stock"]]
    if not new:
        expected_tables.append([3,"retired"])
    assert sorted(tables["rows"]) == expected_tables
    assert sorted(indexes["rows"]) == ([[2,"lookup",2,2,False,None],[3,"single",2,2,True,6]]
                                      if new else [[1,"old_idx",2,2,False,None]])
    assert desc["metadata"]["layout"] == 1+new
    if new:
        assert desc["metadata"]["constraints"][1]["referencesTableId"] == 1
    assert sorted(stock["rows"]) == ([[-1,3,1],[0,None,1],[10,2,2],[11,None,None]]
                                     if new else [[-1,2],[0,None],[8,3]])
    assert plan["plan"]["queries"][0]["sources"][0]["node"] == "IndexLookup"
    assert query["rows"] == ([[-1]] if new else [[8]])


def verify_app(app, db, new, token):
    rs = app.ok(db.path,state_commands(new),access="read")
    check_state(rs,new,token)
    audit(db.path,new,token)
    return rs


def verify_server(db, new, token):
    replies = []
    with db.serve(), db.api() as f:
        for c in state_commands(new):
            if c.startswith("@"):
                req = dict(v=5,id="state",op="inspect")
                if c=="@indexes":
                    req["include"] = ["indexes"]
                if c.startswith("@d "):
                    req["table"] = c[3:]
            else:
                req = request(c,5)
            r = send(f,req)
            del r["id"]
            replies.append(r)
    check_state(replies,new,token)
    audit(db.path,new,token)
    return replies
