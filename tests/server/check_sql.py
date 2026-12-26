"""SQL expression regression, v1 read compatibility and v2 interactive CLI."""
import json
import os
from pathlib import Path
import pty
import socket
import struct
import subprocess as sp
import tempfile
import time

from tests.fixtures.cluster import cluster

ROOT = Path(__file__).resolve().parents[2]


def receive(f):
    size, = struct.unpack("!I", f.read(4))
    assert 0 < size <= 65536
    return json.loads(f.read(size))


def send(f, request):
    data = json.dumps(request).encode()
    f.write(struct.pack("!I", len(data)) + data)
    f.flush()
    return receive(f)


def check(exe, directory, db):
    key = os.urandom(32)
    args = [exe, "-d", directory]
    endpoint = directory / "sql.sock"

    def cli(sql, code=0, secret=key):
        r = sp.run([*args, "--json", "-c", sql], input=secret, capture_output=True, timeout=5)
        assert r.returncode == code and not r.stderr and secret not in r.stdout, r
        return json.loads(r.stdout)

    sp.run([*args, "init"], check=True, timeout=5)
    with sp.Popen([*args, "serve"], stdin=sp.PIPE) as server:
        try:
            server.stdin.write(key)
            server.stdin.close()
            for _ in range(200):
                if endpoint.exists():
                    break
                assert server.poll() is None, "could not start SQL server"
                time.sleep(.01)
            assert endpoint.is_socket()
            sql = "SeLeCt -7 / 2 AS total, (3+4)*8, 2-6, +5; -- test"
            for query in [sql, "SELECT 20/3/2, 7-2-1, 2*-3, 1+2*3",
                          "SELECT -2147483648, 2147483647, +42, (-5)/2",
                          "SELECT 1 - -2, 3 /* test */ + 9, -(7+4)*3"]:
                reference = [int(x) for x in db.sql(query).split("|")]
                assert cli(query)["rows"] == [reference], query
            expected = cli(sql)
            assert expected["rows"] == [[-3, 56, -4, 5]]
            assert expected["columns"][0] == {"name": "total", "type": "INTEGER"}
            assert cli("select -2147483648, 2147483647, 2+3*4, 20/5/2")["rows"] == [
                [-2147483648, 2147483647, 14, 2]]
            assert cli("select " + ",".join(["1"]*128))["rows"] == [[1]*128]
            assert cli("select 1", 1, os.urandom(32))["error"]["code"] == "AUTH_FAILED"
            for stmt, code in [
                ("select 1, 2/0", "DIVISION_BY_ZERO"),
                ("select 1/0, (", "SYNTAX_ERROR"),
                ("select 1; select 2", "SYNTAX_ERROR"),
                ("select 1 +", "SYNTAX_ERROR"),
                ("select 1 /*", "SYNTAX_ERROR"),
                ("select 2147483648", "NUMERIC_OUT_OF_RANGE"),
                ("select -2147483648 / -1", "NUMERIC_OUT_OF_RANGE"),
                ("select 2147483647*2147483647", "NUMERIC_OUT_OF_RANGE"),
                ("select * from articles", "UNKNOWN_TABLE"),
                ("select 1 from arbitrary", "UNKNOWN_TABLE"),
                ("create table t(id integer)", "PERMISSION_DENIED"),
                ("select "+"("*70+"1"+")"*70, "LIMIT_EXCEEDED"),
                ("select "+",".join(["1"]*129), "LIMIT_EXCEEDED"),
                ("select "+"1"*8192, "LIMIT_EXCEEDED"),
            ]:
                result = cli(stmt, 1)
                assert not result["ok"] and "rows" not in result, result
                assert result["error"]["code"] == code and not result["error"]["retryable"], (stmt,result)
            with socket.socket(socket.AF_UNIX) as s:
                s.settimeout(5)
                s.connect(str(endpoint))
                s.sendall(key)
                with s.makefile("rwb") as f:
                    assert receive(f)["ok"]
                    request = dict(v=1, id="1", op="execute", sql=sql)
                    assert send(f, request) == expected | {"v": 1}
                    for patch, error in [
                        (dict(v=6), "UNSUPPORTED"),
                        (dict(sql="select * from articles"), "UNSUPPORTED"),
                        (dict(sql="create table t(id integer primary key)"), "UNSUPPORTED"), (dict(op="inspect"), "UNSUPPORTED"),
                        (dict(sql="select 1\0;"), "INVALID_INPUT"),
                        (dict(sql="select 3/0"), "DIVISION_BY_ZERO"),
                        (dict(params=[]), "INVALID_INPUT"),
                    ]:
                        assert send(f, request | patch)["error"]["code"] == error
                    assert send(f, request) == expected | {"v": 1}
            stream = b"select (1\n+2); select /* ; */ 7; -- ;\n\\q\n"
            r = sp.run(args, input=key+stream, capture_output=True, timeout=5)
            assert r.returncode == 0 and r.stdout == b"?column?\n3\n(1 row)\n?column?\n7\n(1 row)\n", r
            master, slave = pty.openpty()
            try:
                with tempfile.TemporaryFile() as credential:
                    credential.write(key)
                    credential.seek(0)
                    fd = credential.fileno()
                    with sp.Popen([*args, "--key-fd", str(fd)], stdin=slave,
                                  pass_fds=(fd,), stdout=sp.PIPE, stderr=sp.PIPE) as proc:
                        os.write(master, b"SELECT 42 AS answer;\n\\q\n")
                        output, prompts = proc.communicate(timeout=5)
                        assert proc.returncode == 0 and output == b"answer\n42\n(1 row)\n"
                        assert prompts == b"sql> sql> "
            finally:
                os.close(master)
                os.close(slave)
            assert {p.name for p in directory.iterdir()} == {"SQL_FORMAT", "data", "sql.sock"}
        finally:
            server.terminate()
    assert cli("select 1", 1)["error"] == {"code":"TRANSPORT_ERROR", "retryable":True}
    print(exe.parent.name, "SQL API, CLI, authentication, bounds, errors and initialized directory OK")


if __name__ == "__main__":
    with cluster() as db:
        print("Integer results compared with PostgreSQL", db.sql("SHOW server_version"))
        for mode in ("debug", "release"):
            with tempfile.TemporaryDirectory() as tmp:
                check(ROOT / "out" / mode / "naxus-dbms", Path(tmp), db)
