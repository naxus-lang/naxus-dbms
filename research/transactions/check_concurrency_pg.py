"""Compare controlled interleavings on an isolated PostgreSQL 19 instance."""
from contextlib import contextmanager
import json
import os
import select
import subprocess as sp
import time
from tempfile import TemporaryFile

from check_postgres import DIGEST, ROOT, isolated, psql, ready, require, sql

READ = "SELECT string_agg(k||n,',' ORDER BY k) FROM t"
OLD = ["a1,c1,e1,z1"]
NEW = ["a2,e1,y1,z1"]
RC, RR, SERIAL = "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"


class Session:
    def __init__(self, child):
        self.child = child

    def send(self, command):
        # Exactly one outstanding statement. psql substitutes SQLSTATE after
        # the statement has completed, including serialization failures.
        self.child.stdin.write((command+";\n\\echo __END__ :SQLSTATE\n").encode())
        self.child.stdin.flush()

    def receive(self, expected="00000"):
        result = b""
        deadline = time.monotonic()+12
        while True:
            ready_fds, _, _ = select.select([self.child.stdout], [], [], max(0, deadline-time.monotonic()))
            require(ready_fds, ("psql timeout", result))
            part = os.read(self.child.stdout.fileno(), 4096)
            require(part, ("psql closed", result))
            result += part
            if b"__END__ " in result and result.endswith(b"\n"):
                lines = result.decode().splitlines()
                if isinstance(expected, tuple):
                    require(lines[-1] in ["__END__ "+state for state in expected], (expected, lines))
                    return lines[-1].split()[-1], lines[:-1]
                require(lines[-1] == "__END__ "+expected, (expected, lines))
                if expected != "00000":
                    return []
                return lines[:-1]

    def query(self, command, expected="00000"):
        self.send(command)
        return self.receive(expected)


@contextmanager
def session(cid):
    command = [*psql(cid), "-v", "ON_ERROR_STOP=0", "-v", "VERBOSITY=terse"]
    # Docker multiplexes stdout and stderr independently. Keep diagnostic
    # text outside the result protocol, especially for expected SQL errors.
    with TemporaryFile() as errors, sp.Popen(["docker", *command], stdin=sp.PIPE,
                                              stdout=sp.PIPE, stderr=errors) as child:
        try:
            client = Session(child)
            client.query("SET statement_timeout='10s'")
            client.pid = int(client.query("SELECT pg_backend_pid()")[0])
            yield client
        except Exception:
            errors.seek(0)
            print(errors.read()[-1000:])
            raise
        finally:
            if child.poll() is None:
                child.stdin.close()
                child.wait(timeout=15)


def blocked(observer, waiter, holder):
    deadline = time.monotonic()+4
    while time.monotonic() < deadline:
        if observer.query(f"SELECT {holder.pid}=ANY(pg_blocking_pids({waiter.pid}))") == ["t"]:
            return
        time.sleep(0.01)
    raise AssertionError("second session never waited on the first")


def reset(observer):
    observer.query("TRUNCATE t")
    observer.query("INSERT INTO t VALUES ('a',1),('c',1),('e',1),('z',1)")


def visibility(first, second, observer, level):
    reset(observer)
    first.query("BEGIN ISOLATION LEVEL "+level)
    require(first.query(READ) == OLD, "initial view")
    second.query("BEGIN")
    second.query("UPDATE t SET n=2 WHERE k='a'")
    second.query("DELETE FROM t WHERE k='c'")
    second.query("INSERT INTO t VALUES ('y',1)")
    require(first.query(READ) == OLD and observer.query(READ) == OLD, "dirty read")
    second.query("COMMIT")
    observed = first.query(READ)
    require(observed == (NEW if level == RC else OLD), (level, observed))
    first.query("COMMIT")
    require(first.query(READ) == NEW, "new view")
    return observed[0]


def same(first, second, observer, level, mode):
    reset(observer)
    for client in (first, second):
        client.query("BEGIN ISOLATION LEVEL "+level)
        require(client.query("SELECT n FROM t WHERE k='a'") == ["1"], "same base")
    first.query("UPDATE t SET n=2 WHERE k='a'")
    statement = {"add": "SET n=n+1 WHERE k='a'", "constant": "SET n=2 WHERE k='a'",
                 "conditional": "SET n=2 WHERE k='a' AND n=1"}[mode]
    second.send("UPDATE t "+statement+" RETURNING n")
    blocked(observer, second, first)
    first.query("COMMIT")
    if level == RC:
        rows = second.receive()
        second.query("COMMIT")
        require(rows == {"add": ["3"], "constant": ["2"], "conditional": []}[mode], (mode, rows))
        outcome = "zero rows" if not rows else "committed"
    else:
        second.receive("40001")
        second.query("ROLLBACK")
        outcome = "40001"
    raw = int(observer.query("SELECT n FROM t WHERE k='a'")[0])
    require(raw == (3 if mode == "add" and level == RC else 2), (mode, raw))
    if outcome != "committed":
        # Recompute the increment from fresh data on retry.
        second.query("BEGIN ISOLATION LEVEL "+level)
        require(second.query("UPDATE t SET n=n+1 WHERE k='a' RETURNING n") == ["3"], "retry")
        second.query("COMMIT")
    final = int(observer.query("SELECT n FROM t WHERE k='a'")[0])
    require(final == (2 if mode == "constant" and level == RC else 3), "counter")
    return [outcome, raw, final]


def separate(first, second, observer, level):
    reset(observer)
    first.query("BEGIN ISOLATION LEVEL "+level)
    require(first.query("UPDATE t SET n=n+1 WHERE k='a' RETURNING n") == ["2"], "first")
    second.query("BEGIN ISOLATION LEVEL "+level)
    allowed = ("00000", "40001") if level == SERIAL else ("00000",)
    status, values = second.query("UPDATE t SET n=n+1 WHERE k='z' RETURNING n", allowed)
    require(observer.query(READ) == OLD, "uncommitted pair")
    first.query("COMMIT")
    if status == "00000":
        require(values == ["2"], "second")
        status, _ = second.query("COMMIT", allowed)
        phase = "COMMIT"
    else:
        second.query("ROLLBACK")
        phase = "UPDATE"
    if status == "40001":
        require(observer.query(READ) == ["a2,c1,e1,z1"], "aborted update visible")
        second.query("BEGIN ISOLATION LEVEL "+level)
        second.query("UPDATE t SET n=n+1 WHERE k='z'")
        second.query("COMMIT")
    require(observer.query(READ) == ["a2,c1,e1,z2"], "separate updates")
    return "both committed" if status == "00000" else "40001 on "+phase+", retry committed"


def skew(first, second, observer, level):
    reset(observer)
    count = "SELECT count(*) FROM t WHERE k IN ('a','z')"
    for client in (first, second):
        client.query("BEGIN ISOLATION LEVEL "+level)
        require(client.query(count) == ["2"], "guard")
    first.query("DELETE FROM t WHERE k='a'")
    second.query("DELETE FROM t WHERE k='z'")
    first.query("COMMIT")
    second.query("COMMIT", "40001" if level == SERIAL else "00000")
    left = int(observer.query(count)[0])
    require(left == int(level == SERIAL), (level, left))
    return left


def duplicate(first, second, observer):
    reset(observer)
    first.query("BEGIN")
    first.query("INSERT INTO t VALUES ('y',1)")
    second.query("BEGIN")
    second.send("INSERT INTO t VALUES ('y',2)")
    blocked(observer, second, first)
    first.query("COMMIT")
    second.receive("23505")
    second.query("ROLLBACK")
    require(observer.query("SELECT n FROM t WHERE k='y'") == ["1"], "duplicate")


def main():
    with isolated() as cid:
        ready(cid)
        settings = sql(cid, "SHOW server_version; SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;")
        require(settings.splitlines()[1:] == [b"on"]*3, settings)
        sql(cid, "CREATE TABLE t(k text PRIMARY KEY,n int NOT NULL)")
        rounds = []
        with session(cid) as first, session(cid) as second, session(cid) as observer:
            for i in range(3):
                if i == 1:
                    clients = [second, first, observer]
                else:
                    clients = [first, second, observer]
                result = {}
                for level in (RC, RR, SERIAL):
                    row = dict(visibility=visibility(*clients, level), guard_left=skew(*clients, level))
                    for mode in ("add", "constant", "conditional"):
                        row[mode] = same(*clients, level, mode)
                    row["separate"] = separate(*clients, level)
                    result[level] = row
                duplicate(*clients)
                result["duplicate"] = "23505"
                rounds.append(result)
                print("round", i+1, result, flush=True)
        require(rounds[0] == rounds[1] == rounds[2], "inconsistent PG results")
        report = dict(settings=settings.decode().splitlines(), image=DIGEST, rounds=rounds)
        (ROOT/"out/concurrency-pg.json").write_text(json.dumps(report, indent=2)+"\n")


if __name__ == "__main__":
    main()
