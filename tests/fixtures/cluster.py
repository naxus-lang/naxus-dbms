"""Private, socket-only PostgreSQL cluster for the native bulk comparison."""
from contextlib import contextmanager
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
from tempfile import mkdtemp
import time

CONFIG = """
listen_addresses = ''
unix_socket_permissions = 0700
port = 55439
fsync = on
wal_sync_method = fsync
synchronous_commit = on
full_page_writes = on
shared_buffers = '256MB'
work_mem = '64MB'
maintenance_work_mem = '256MB'
max_parallel_workers_per_gather = 0
max_parallel_maintenance_workers = 0
max_wal_size = '12GB'
checkpoint_timeout = '30min'
jit = off
autovacuum = off
log_line_prefix = ''
log_min_duration_statement = 0
"""


class Cluster:
    def __init__(self, root):
        self.root = root
        self.pg = root/"pg"
        self.log = root/"pg.log"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        self.env["LC_ALL"] = "C"
        self.bin = Path(sp.check_output(["pg_config", "--bindir"], text=True, env=self.env).strip())

    def ctl(self, *args):
        sp.run([self.bin/"pg_ctl", "-D", self.pg, "-w", "-l", self.log, *args],
               stdout=sp.DEVNULL, check=True, env=self.env)

    def init(self):
        sp.run([self.bin/"initdb", "-D", self.pg, "--no-locale", "-E", "UTF8",
                "-A", "trust", "-U", "nxbench"], stdout=sp.DEVNULL, check=True, env=self.env)
        with (self.pg/"postgresql.conf").open("a") as f:
            f.write(CONFIG + f"unix_socket_directories = '{self.root}'\n")
        self.ctl("start")

    def sql(self, sql):
        return sp.check_output([self.bin/"psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                                "-h", self.root, "-p", "55439", "-d", "postgres",
                                "-U", "nxbench", "-c", sql], env=self.env, text=True).strip()

    def timed(self, sql):
        # One simple-query message. Its duration includes COMMIT when specified.
        with self.log.open("rb") as f:
            f.seek(0, 2)
            start = time.perf_counter_ns()
            self.sql("/*nxbulk*/ " + sql)
            wall = time.perf_counter_ns() - start
            log = f.read()
        times = re.findall(rb"duration:\s*([\d.]+) ms\s+statement: /\*nxbulk\*/", log)
        if len(times) != 1:
            raise ValueError(log[-1024:])
        return dict(ns=round(float(times[0])*1e6), wall_ns=wall)


@contextmanager
def cluster():
    root = Path(mkdtemp(prefix="nxbulk-", dir="/tmp" if os.uname().sysname=="Linux" else "/private/tmp"))
    db = Cluster(root)
    try:
        db.init()
        yield db
    finally:
        if (db.pg/"postmaster.pid").exists():
            db.ctl("-m", "fast", "stop")
        shutil.rmtree(root)
