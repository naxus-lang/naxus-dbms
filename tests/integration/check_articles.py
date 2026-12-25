"""M29.5 differential checks against a private PostgreSQL cluster."""
import json
from pathlib import Path
import struct
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.build import ROOT
from tests.concurrency.check_transactions import pack, require, transaction
from tests.fixtures.cluster import cluster

MAX = 2147483647
DDL = """CREATE TABLE articles (
 id integer PRIMARY KEY CHECK(id>0),
 published smallint NOT NULL CHECK(published IN (0,1)),
 score smallint NOT NULL CHECK(score BETWEEN 0 AND 96),
 revision integer NOT NULL CHECK(revision>=0),
 body bytea NOT NULL CHECK(octet_length(body)<=512))"""


def row(i, published, score, revision=0, body=b""):
    return struct.pack(">I", i), struct.pack(">BBI", published, score, revision)+body


def request(hint, low=1, high=MAX, state=1, minimum=0):
    return struct.pack(">BBBBII", 5, hint, state, minimum, low, high)


def sql_query(low=1, high=MAX, state=1, minimum=0):
    condition = "" if state == 2 else f"AND published={state}"
    return f"""SELECT int4send(id),set_byte(set_byte(decode('0000','hex'),0,published),1,score)
        ||int4send(revision)||body FROM articles WHERE id BETWEEN {low} AND {high}
        {condition} AND score>={minimum} ORDER BY score DESC,id"""


def pg_copy(db, sql):
    return sp.check_output([db.bin/"psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                            "-h", db.root, "-p", "55439", "-d", "postgres", "-U", "nxbench",
                            "-c", f"COPY ({sql}) TO STDOUT (FORMAT binary)"], env=db.env)


class Native:
    def __init__(self, root, profile="release"):
        self.root = root
        self.exe = ROOT/"out"/profile/"kv-bulk"

    def run(self, command, data, code=0):
        p = sp.run([self.exe, command], cwd=self.root, input=data, capture_output=True, timeout=180)
        require(p.returncode == code, (command, code, p.returncode, p.stderr[-800:]))
        return p.stdout, [json.loads(line) for line in p.stderr.splitlines()] if not code else []

    def view(self, data=b""):
        out, log = self.run("tx-view", data)
        ready = next(line for line in log if "ready" in line)
        return (ready["token"], ready["seq"]), out, log

    def compare(self, db, query, expected=None):
        want = pg_copy(db, sql_query(*query))
        if expected is not None:
            require(want == pack(expected), ("PG oracle", query))
        v, data, log = self.view(b"".join(request(h, *query) for h in (1, 2, 0)))
        require(data == want*3, ("plan mismatch", query))
        plans = [x for x in log if "plan" in x]
        indexed = (self.root/"tree.nxb").read_bytes()[:3] in (b"NXA",b"NXD")
        public = indexed and query[2] == 1
        full = query[:2] == (1, MAX)
        require([x["plan"] for x in plans] == ["scan", "range", "public" if public else "scan" if full else "range"], plans)
        require([x["reason"] for x in plans] == ["forced"]*2+["published" if public else "full-domain" if full else "bounded"], plans)
        counts = [x["rows"] for x in log if x.get("mode") == 5]
        if indexed:
            require(plans[1]["bodies"] == counts[1], plans)
            require(plans[2]["bodies"] == counts[2], plans)
        return v, plans


def small(db, nx):
    a, b, c = row(1, 1, 0), row(2, 1, 96, 1, b"b"), row(3, 0, 96)
    d, e = row(4, 1, 96, MAX, bytes(512)), row(MAX, 1, 88)
    db.sql(DDL+f"""; INSERT INTO articles VALUES (1,1,0,0,''),(2,1,96,1,'b'),(3,0,96,0,''),
        (4,1,96,{MAX},decode(repeat('00',512),'hex')),({MAX},1,88,0,'')""")
    nx.run("article-load", pack([a, row(2, 0, 97)]), 2)
    nx.run("article-load", pack([a, b, c, d, e]))
    v, _ = nx.compare(db, (1, MAX, 2, 0), [b, c, d, e, a])
    for query, expected in [((2, 4, 1, 96), [b, d]), ((1, 3, 0, 0), [c]),
                            ((MAX, MAX, 1, 88), [e]), ((5, 10, 2, 0), [])]:
        nx.compare(db, query, expected)
    for args in [(3,), (0, 0), (0, 4, 3), (0, 1, MAX+1), (0, 1, 2, 3), (0, 1, 2, 0, 97)]:
        nx.run("tx-view", request(*args), 2)
    add = (6, [row(5, 1, 50)])
    insert = "INSERT INTO articles VALUES (5,1,50,0,'');"
    for bad, sql, code in [
        (a, "(1,1,0,0,'')", 5), (row(0, 1, 0), "(0,1,0,0,'')", 2),
        (row(6, 2, 0), "(6,2,0,0,'')", 2), (row(6, 1, 97), "(6,1,97,0,'')", 2),
        (row(6, 1, 0, MAX+1), "(6,1,0,-2147483648,'')", 2),
        (row(6, 1, 0, 0, bytes(513)), "(6,1,0,0,decode(repeat('00',513),'hex'))", 2)]:
        nx.run("article-apply", transaction(v, add, (6, [bad])), code)
        failure = sp.run([db.bin/"psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
                          "-h", db.root, "-p", "55439", "-d", "postgres", "-U", "nxbench",
                          "-c", "BEGIN;"+insert+"INSERT INTO articles VALUES "+sql+";COMMIT"],
                         env=db.env, capture_output=True)
        state = b"23505" if code == 5 else b"23514"
        require(failure.returncode == 1 and state in failure.stderr, failure.stderr)
        require(nx.compare(db, (1, MAX, 2, 0), [b, c, d, e, a])[0] == v, "partial commit")
    for op, bad, code in [(7, row(1, 0, 97), 2), (6, (b"x", b""), 2),
                          (7, (a[0], bytes(5)), 2), (8, (bytes(4), b""), 2),
                          (8, (row(8, 1, 1)[0], b""), 11)]:
        nx.run("article-apply", transaction(v, add, (op, [bad])), code)
        require(nx.view(b"\x03")[:2] == (v, pack([a, b, c, d, e])), "rollback")
    updated = row(3, 1, 50, 2, b"\xff")
    changes = transaction(v, add, (7, [updated]), (8, [(b[0], b"")]))
    with sp.Popen([nx.exe, "tx-view"], cwd=nx.root, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.PIPE) as old:
        ready = json.loads(old.stderr.readline())
        require((ready["token"], ready["seq"]) == v, ready)
        nx.run("article-apply", changes)
        out, err = old.communicate(request(1, 2, 4)+request(2, 2, 4)+request(0, 2, 4), timeout=30)
        require(old.returncode == 0 and out == pack([b, d])*3, err)
    nx.run("article-apply", changes, 10)
    db.sql("BEGIN;"+insert+"""UPDATE articles SET published=1, score=50, revision=2,
        body=decode('ff','hex') WHERE id=3; DELETE FROM articles WHERE id=2; COMMIT""")
    new, _ = nx.compare(db, (1, MAX, 2, 0), [d, e, updated, add[1][0], a])
    require(new[1] == v[1]+1, "sequence")
    nx.compare(db, (2, 5, 1, 50), [d, updated, add[1][0]])
    db.sql("DROP TABLE articles")


if __name__ == "__main__":
    with cluster() as db:
        for profile in ("debug", "release"):
            with TemporaryDirectory() as root:
                small(db, Native(Path(root), profile))
                print(profile, "articles OK")
