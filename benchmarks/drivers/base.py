"""Connections and common SQL for the isolated Docker project."""
from contextlib import closing, contextmanager
import time

from datasets.articles import check, check_articles


class Engine:
    def plan(self, sql):
        return self.read("EXPLAIN " + sql)

    def finish_plans(self):
        """End the planning transaction if there is one."""

    def verify(self):
        sql = f"SELECT id, published, score, revision, body FROM {self.table} ORDER BY id"
        return check_articles(self.read(sql))

    def prepare_timer(self, stack, cases):
        """Drivers with server-side timing resources register cleanup here."""


class Relational(Engine):
    body_type = "VARCHAR"
    suffix = ""
    ping = "SELECT 1"
    explain = "EXPLAIN "

    def __init__(self, stack, table, initialize):
        self.table = table
        deadline = time.monotonic() + 240
        while True:
            try:
                with closing(self.connect(admin=True)) as con, con.cursor() as cur:
                    cur.execute(self.ping)
                    check(cur.fetchone(), (1,))
                break
            except self.connection_error:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(3)
        with self.session(admin=True) as (_, cur):
            cur.execute(self.settings_sql)
            self.settings = dict(cur.fetchall())
            self.settings["isolation_requested"] = "READ COMMITTED"
            if initialize:
                self.initialize(cur)
        self.con, self.cur = stack.enter_context(self.session())

    def initialize(self, cur):
        """Create any required database-specific resources on first use."""

    @contextmanager
    def session(self, admin=False):
        with closing(self.connect(admin=admin)) as con, con.cursor() as cur:
            for statement in self.session_sql:
                cur.execute(statement)
            con.commit()
            yield con, cur

    def read(self, sql):
        self.cur.execute(sql)
        return self.cur.fetchall()

    def commit_update(self, sql):
        self.cur.execute(sql)
        count = self.cur.rowcount
        self.con.commit()
        return count

    def verify(self):
        self.cur.arraysize = 1024
        self.cur.execute(f"SELECT id, published, score, revision, body FROM {self.table} ORDER BY id")
        return check_articles(self.cur)

    def plan(self, sql):
        return self.read(self.explain + sql)

    def finish_plans(self):
        self.con.rollback()

    def setup(self):
        self.cur.execute(f"""CREATE TABLE {self.table} (
            id INTEGER PRIMARY KEY, published INTEGER NOT NULL, score INTEGER NOT NULL,
            revision INTEGER NOT NULL, body {self.body_type}(512) NOT NULL){self.suffix}""")
        self.cur.execute(f"""INSERT INTO {self.table} (id,published,score,revision,body)
            SELECT n, CASE WHEN MOD(n,1000)=0 THEN 1 ELSE 0 END, MOD(n,97), 0,
            RPAD('a',512,'b') FROM ({self.source}) src ORDER BY n""")
        self.con.commit()
        self.cur.execute(f"CREATE INDEX idx_{self.table} ON {self.table}(published)")
        self.con.commit()
        self.analyze()
        self.con.commit()
