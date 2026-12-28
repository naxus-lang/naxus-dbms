"""One durable record per explicit transaction, even across four indexed edits."""
from tests.embedded_sql.pipeline import records
from tests.embedded_sql.storage_fixture import Database, private_db, server_group
from tests.server.check_sql_queries import query
from tests.server.check_sql_tables import contents
from tests.server.sql_fixture import ADMIN, published


SETUP = ["create table items(k integer primary key,v integer)",
         "create index by_v on items(v)",
         "insert into items values(1,0),(2,0),(3,0),(4,0)"]
LOOK = "select count(*),sum(v) from items"


def edit(writer, value):
    query(writer, "begin")
    for k in range(1, 5):
        r = query(writer, f"update items set v=v+1 where k={k} returning v")
        assert r["rows"] == [[value]] and r["outcome"] == "pending"


def commit(writer, value):
    edit(writer, value)
    result = query(writer, "commit")
    assert result["outcome"] == "committed"
    assert int(result["generation"]["seq"]) == value+1
    return result["generation"]


def check(reader, value):
    r = query(reader, LOOK)
    assert r["rows"] == [["4", str(4*value)]], r
    assert sorted(query(reader, f"select k from items where v={value}")["rows"]) == [[1],[2],[3],[4]]
    return r["generation"]


def limit(faults, app):
    with private_db(faults) as db:
        db.init()
        server_group(db, SETUP)
        with db.serve(NX_SQL_IDLE_MS="1000"), db.api(ADMIN) as writer, db.api() as reader, db.api() as old:
            query(old, "begin")
            base = check(old, 0)
            commit(writer, 1)
            path = db.path/"data"
            head = (path/"tree.nxb").read_bytes()
            for value in range(2, 129):
                current = commit(writer, value)
            records(path, 127)
            assert (path/"tree.nxb").read_bytes() == head
            assert check(reader, 128) == current and check(old, 0) == base
            cut = commit(writer, 129)
            published(db, cut)
            assert check(reader, 129) == cut and check(old, 0) == base
            query(old, "rollback")
            commit(writer, 130)
        assert app.ok(db.path, [LOOK])[0]["rows"] == [["4","520"]]
        with db.serve(), db.api() as reader:
            check(reader, 130)


def boundaries(faults):
    with private_db(faults) as db:
        db.init()
        server_group(db, SETUP)
        with db.serve(NX_SQL_IDLE_MS="200"), db.api(ADMIN) as a, db.api(ADMIN) as b:
            commit(a, 1)
            previous = commit(a, 2)
            # Even when BEGIN has no storage requests, the previous batch
            # must reach disk while the new transaction is idle.
            query(a, "begin")
            published(db, previous)
            query(a, "rollback")
            edit(a, 3)
            assert check(b, 2) == previous
            assert query(a, "commit")["outcome"] == "committed"
            previous = commit(a, 4)
            edit(a, 5)
            published(db, previous)
            query(a, "rollback")
            check(b, 4)
            commit(a, 5)
            edit(a, 6)
            query(a, "alter table items add column extra integer default 7")
            result = query(a, "commit")
            # DDL must force publication, even after earlier indexed edits.
            assert not any(p.stat().st_size for p in (db.path/"data/wal.d").iterdir())
            assert check(b, 6) == result["generation"]
            assert query(b, "select extra from items where k=1")["rows"] == [[7]]
            commit(a, 7)
            commit(a, 8)
            edit(a, 9)
            winner = query(b, "update items set v=v+2")
            assert query(a, "commit", "GENERATION_CONFLICT")["outcome"] == "not_committed"
            query(a, "rollback")
            assert check(a, 10) == winner["generation"]


def interrupted(faults, server, app, stop, value):
    with private_db(faults) as db:
        db.init()
        server_group(db, SETUP)
        with db.serve(NX_SQL_IDLE_MS="1000", NX_BULK_KILL=stop), db.api(ADMIN) as writer:
            with db.api() as old:
                first = commit(writer, 1)
                query(old, "begin")
                assert check(old, 1) == first
                for i in range(2, value):
                    commit(writer, i)
                edit(writer, value)
                lost = query(writer, "commit", "OUTCOME_UNKNOWN")
                assert lost["outcome"] == "unknown"
                assert check(old, 1) == first
                query(old, "rollback")
        path = db.path/"data"
        records(path, value-1)
        before = contents(path)
        app.run(db.path, code=6)
        assert contents(path) == before
        # No replay by the client. Recover in server mode and check twice.
        other = Database(server, db.path)
        for _ in range(2):
            with other.serve(), other.api() as reader:
                assert check(reader, value) == dict(first, seq=str(value+1))
        assert app.ok(db.path, [LOOK])[0]["rows"] == [["4",str(4*value)]]


def explicit_batch(faults, server, app):
    limit(faults, app)
    boundaries(faults)
    interrupted(faults, server, app, "sql-batch-synced", 11)
    interrupted(faults, server, app, "sql-unpinned-pending", 2)
    print(faults.parent.name, "explicit batch, idle, pin, rollback, DDL, conflict and lost COMMIT OK", flush=True)
