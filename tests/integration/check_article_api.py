"""M29.7 PostgreSQL comparison and lost acknowledgements on the normal server."""
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
import socket
from tempfile import TemporaryDirectory

from tests.integration.article_api import api, native, postgres, FAILED, UNKNOWN, success
from tests.integration.check_articles import DDL, MAX, Native, cluster, pg_copy, sql_query, request
from tests.server.check_server import table, server, connect, frame, version

ALL = [1, MAX, 2, 0]
C = [3, 1, 20, 3, (bytes(range(256))*2).hex()]
D = [1, 1, 60, 4, "ff00"]


def discard(listener, nx, after):
    # Drop before forwarding, or suppress a complete success from the server.
    client, _ = listener.accept()
    with client, connect(nx) as upstream:
        client.settimeout(10)
        size = int.from_bytes(client.recv(4, socket.MSG_WAITALL), "big")
        payload = client.recv(size, socket.MSG_WAITALL)
        if after is None:
            return
        upstream.sendall(frame(payload))
        ack = frame(b"\0"+version(after))
        assert upstream.recv(len(ack), socket.MSG_WAITALL) == ack


def lost(nx, change, after):
    with TemporaryDirectory(dir="/private/tmp") as tmp, socket.socket(socket.AF_UNIX) as listener:
        proxy = Native(Path(tmp))
        listener.settimeout(10)
        listener.bind(str(proxy.root/"article.sock"))
        listener.listen()
        with ThreadPoolExecutor(1) as pool:
            task = pool.submit(discard, listener, nx, after)
            assert api(partial(native, proxy), *change) == UNKNOWN
            task.result()


def check(db, nx, initial):
    db.sql(DDL+f"""; INSERT INTO articles VALUES
        (1,1,20,1,'first'),(2,0,96,2,'hidden');
        CREATE TABLE generation(token numeric(20), seq bigint);
        INSERT INTO generation VALUES ({initial[0]},0);
        CREATE ROLE reader; GRANT SELECT ON articles,generation TO reader""")
    left, right = partial(native, nx), partial(postgres, db)
    v = initial

    def verify():
        a = api(left, "search", ALL)
        assert a == api(right, "search", ALL) and a[1][:2] == ["ok", list(v)]
        assert nx.view(request(0, *ALL))[:2] == (v, pg_copy(db, sql_query(*ALL)))

    def compare(op, args, ok=True, reader=False, old=None):
        nonlocal v
        change = op, args, old or v, reader
        before = nx.view(b"\x03")[:2]
        a = api(left, *change)
        assert a == api(right, *change), (op, a[0])
        if ok:
            v = v[0], v[1]+1
            assert a == success(v, [])
        else:
            assert a == FAILED and nx.view(b"\x03")[:2] == before
        verify()

    with server(nx):
        verify()
        compare("insert", C)
        for op, args, ids in [
            ("get", [2], [2]), ("get", [4], []), ("search", [1, 3, 1, 20], [1, 3]),
            ("search", [1, 3, 0, 96], [2]), ("search", [1, 3, 1, 21], [])]:
            a = api(left, op, args)
            assert a == api(right, op, args) and a[0] == 200
            assert [item[0] for item in a[1][2]] == ids
        compare("insert", C, False)
        compare("update", D, False, reader=True)
        compare("update", D, False, old=initial)
        compare("update", [4, *D[1:]], False)
        compare("delete", [4], False)
        for invalid in ([0, *D[1:]], [4, 2, 0, 0, ""], [4, 1, 97, 0, ""],
                        [4, 1, 0, 0, "00"*513]):
            compare("insert", invalid, False)
        compare("update", D)
        compare("delete", [2])
        change = "update", [1, 0, 96, 5, "0001"], v, False
        lost(nx, change, None)
        verify()
        v = v[0], v[1]+1
        lost(nx, change, v)
        assert api(right, *change) == success(v, [])
    with server(nx):
        verify()
        compare(*change[:2], False, old=change[2])
        compare("update", D)
        compare(*change[:2], False, old=change[2])
        print("HTTP CRUD, filters, errors, lost ack, restart, replay, PG state OK, seq", v[1])


if __name__ == "__main__":
    with cluster() as db, table() as (nx, initial):
        check(db, nx, initial)
