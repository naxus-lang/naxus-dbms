"""Run a Naxus consumer without a server, then compare the same v5 statements."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.concurrency.check_sql_branch import image
from tests.integration.check_bulk import pack
from tests.embedded_sql import sessions
from tests.server.check_sql_queries import SETUP, QUERIES, query, scalar_cases
from tests.server.sql_fixture import ADMIN, Database
from tools.build.embedded import ROOT, build

CASES = [
    ("create table bins (qty integer, id integer primary key)", None),
    ("insert into bins values (null,-1),(0,0),(42,1) returning *", None),
    ("select * from bins where id=-1", None),
    ("select * from bins where id=42", None),
    ("select qty from bins where id>=0", None),
    ("insert into bins values (1,2),(2,0) returning *", "DUPLICATE_KEY"),
    ("insert into bins values (1,2),(2,2)", "DUPLICATE_KEY"),
    ("insert into bins values (1,2); select 2", "SYNTAX_ERROR"),
    ("insert into bins values (1, null)", "NOT_NULL"),
    ("select * from bins where id=2", None),
    ("create table bins (id integer primary key)", "DUPLICATE_TABLE"),
    ("create table no_pk (id integer)", "INVALID_DEFINITION"),
    ("select * from no_pk", "UNKNOWN_TABLE"),
    ("/* 日本語 */ select 1/0", "DIVISION_BY_ZERO"),
    ("select 1; select 2", "SYNTAX_ERROR"),
    ("select 42".ljust(8192), None),
    ("select 42".ljust(8193), "LIMIT_EXCEEDED"),
    ("select 42 --"+"界"*2727, "LIMIT_EXCEEDED"),
    ("select CoUnT /* c */ (qty),SuM(qty) from bins", None),
    ("select ExIsTs -- x\n(select 1 from bins where id=1)", None),
    ("select count /*", "SYNTAX_ERROR"),
    ("select unknown /* foo */ (qty) from bins", "UNSUPPORTED"),
    ("select * from bins", None),
]
DISALLOWED = ["explain delete from bins", "select * from bins order by qty"]


# Disjoint ranges of <=15 entries for this fixture, from the catalog through
# the last user table. Read every logical key and value, not physical offsets.
CUTS = [b"\x00", b"\x1f", b"\x20\x00\x00\x00\x02", b"\xff"]
RANGES = list(zip(CUTS, CUTS[1:]))


def consume(app, home, commands, faults=False, pages=None):
    env = dict(os.environ, TMPDIR=str(home/"missing"))
    payload = b"input"
    if pages is not None:
        for bounds in RANGES:
            block = pack([bounds])
            payload += bytes([len(block)]) + block
    result = sp.run([app, *commands], cwd=home, env=env, input=payload,
                    capture_output=True, timeout=60)
    assert result.returncode == 0 and not result.stderr, (result.returncode, result.stderr, result.stdout[-400:])
    assert list(home.iterdir()) == [home/"source"] and (home/"source").read_bytes() == b"original"
    lines = result.stdout.splitlines()
    assert json.loads(lines.pop())["rows"] == [[123]]  # still owned after close and reopen
    if faults:
        after = json.loads(lines.pop())
        assert sorted(after["rows"]) == [[1],[2]] and after["generation"]["seq"] == "2"
        for expected in ("TRANSACTION_TIMEOUT", "INTERNAL_ERROR"):
            failed = json.loads(lines.pop())
            assert failed["error"] == {"code":expected, "retryable":False}
            assert failed["tx"] == "failed" and failed["outcome"] == "not_committed"
    if pages is not None:
        pages.extend(bytes.fromhex(line.decode()) for line in lines[-len(RANGES):])
        del lines[-len(RANGES):]
    if not commands:
        # 10 COPY bytes + 9 key bytes + at least 3 value bytes per tuple.
        assert 50000*22 > 1<<20
        assert json.loads(lines.pop())["rows"] == [["50000",str(sum(range(50000)))]]
        print("50,000 rows, aggregate over >1 MiB of COPY tuples OK")
    assert len(lines) == len(commands)*2
    replies = []
    for sql, raw, body in zip(commands, lines[::2], lines[1::2], strict=True):
        code, reply = int(raw), json.loads(body)
        assert reply["v"] == 5 and reply["ok"] == (code == 0), (sql[:100], code, reply)
        if code:
            assert not {"rows","columns","plan"}.intersection(reply)
            assert not reply["error"]["retryable"]
        replies.append(reply)
    return replies


def check(app, home, faults):
    scalar = list(scalar_cases())
    cmds = [*SETUP, *QUERIES, *(sql for sql, _ in scalar), *(sql for sql, _ in CASES)]
    pages = []
    replies = consume(app, home, [*cmds, *DISALLOWED, "select * from bins"], faults, pages)
    assert all(r["ok"] for r in replies[:len(SETUP)+len(QUERIES)])
    start = len(SETUP)+len(QUERIES)
    for (sql, expected), r in zip(scalar, replies[start:start+len(scalar)], strict=True):
        assert r["ok"] and r["rows"] == expected, (sql, r)
    cases = replies[start+len(scalar):len(cmds)]
    for (sql, error), r in zip(CASES, cases, strict=True):
        assert r.get("error", {}).get("code") == error, (sql[:100], r)
    assert cases[2]["rows"] == [[None,-1]] and cases[3]["rows"] == []
    assert sorted(cases[4]["rows"]) == [[0],[42]]
    assert cases[9]["rows"] == []
    assert cases[-5]["rows"] == [["2","42"]]
    assert cases[-4]["rows"] == [[True]] and cases[-4]["rows"][0][0] is True
    assert all(r["error"]["code"] == "UNSUPPORTED" for r in replies[len(cmds):-1])
    assert replies[-1] == cases[-1] and cases[-1]["generation"] == cases[1]["generation"]
    return replies[:len(cmds)], pages


def paging(app, home):
    cmds = ["create table mass (k integer primary key)"]
    n = 0
    for count in [14, 1, 1, 14, 1, 99, *([800]*15)]:
        cmds += ["insert into mass values "+",".join(f"({i})" for i in range(n,n+count)),
                 "select count(*) from mass"]
        n += count
    cmds += ["select * from mass", "select k from mass where k=129",
             "select count(*),sum(k) from mass where k>=15"]
    rows = consume(app, home, cmds)
    for reply in rows[:-3]:
        assert reply["ok"], reply
    assert [int(r["rows"][0][0]) for r in rows[2:-3:2]] == [14,15,16,30,31,130,*range(930,n+1,800)]
    assert rows[-3]["error"]["code"] == "LIMIT_EXCEEDED"
    assert rows[-2]["rows"] == [[129]]
    assert rows[-1]["rows"] == [[str(n-15),str(sum(range(15,n)))]]
    print(n, "rows, page boundaries, point, range, overflow and recovery OK")


def normalized(reply):
    r = dict(reply)
    r.pop("id",None)
    for key in ("before", "generation"):
        if key in r:
            r[key] = r[key]["seq"]
    if "rows" in r:
        r["rows"] = sorted(r["rows"], key=repr)
    return r


def compare(server, actual, pages):
    with TemporaryDirectory() as tmp:
        db = Database(server, Path(tmp)/"db")
        db.init()
        with db.serve(), db.api(ADMIN) as f:
            tests = [(sql,None) for sql in SETUP+QUERIES]
            tests.extend((sql,None) for sql, _ in scalar_cases())
            tests.extend(CASES)
            for (sql,error), other in zip(tests, actual, strict=True):
                expected = query(f,sql,error)
                assert normalized(expected) == normalized(other), (sql[:100],expected,other)
        _,seq,_,records = image(db.path/"data")
        assert seq == int(actual[-1]["generation"]["seq"])
        assert len(records) == 25 and not set(CUTS).intersection(records)
        for (lo,hi), page in zip(RANGES,pages,strict=True):
            assert pack((k,v) for k,v in sorted(records.items()) if lo<=k<=hi) == page
        print(server.parent.name, len(records), "catalog and row key/value pairs identical")
    print(server.parent.name, len(actual), "v5 SQL statements including",len(QUERIES),"common queries and scalar aggregates OK")


def main(sdk, servers):
    with TemporaryDirectory(dir=ROOT/".work") as tmp:
        home, app = Path(tmp)/"home", Path(tmp)/"consumer"
        home.mkdir()
        (home/"source").write_bytes(b"original")
        build(sdk, ROOT/"examples/embedded-sql", app, sql=True)
        imports = set(sp.check_output(["nm", "-u", app], text=True).split())
        forbidden = {"_fork", "_vfork", "_posix_spawn", "_socket", "_socketpair",
                     "_chdir", "_fchdir", "_dup2", "_atexit", "_exit", "__exit",
                     "_pthread_create", "_connect", "_listen", "_sigaction", "_sigprocmask"}
        assert not imports & forbidden, imports & forbidden
        example = sp.run([app], cwd=home, capture_output=True, check=True, timeout=15)
        reply = json.loads(example.stdout)
        assert not example.stderr and sorted(reply["rows"]) == [[2,None],[3,0]]
        assert reply["generation"]["seq"] == "1" and reply["tx"] == "idle"
        for faults in (False, True):
            build(sdk, ROOT/"tests/embedded_sql", app, sql=True, faults=faults)
            replies = check(app,home,faults)
            extended = sessions.standalone(consume,app,home,faults,RANGES)
            if not faults:
                baseline_sessions = extended
                baseline = replies
                paging(app,home)
                consume(app,home,[])
            else:
                assert replies == baseline and extended == baseline_sessions
            print("standalone SQL, ownership, rejection, host state OK, faults",faults)
    # Comparison starts only after the independent app and its DB are gone.
    for server in servers:
        compare(server.resolve(),*baseline)
        sessions.compare(server.resolve(),baseline_sessions,normalized)


if __name__ == "__main__":
    main(Path(sys.argv[1]), list(map(Path,sys.argv[2:])))
