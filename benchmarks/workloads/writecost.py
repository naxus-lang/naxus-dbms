"""Compare confirmed primary-key replacements, reads, and checkpoint-inclusive bytes."""
from contextlib import ExitStack
from importlib.metadata import version
import json
from pathlib import Path
from random import Random
import re
import secrets
import sys
import tempfile
import time

from datasets.articles import check
from workloads.common import mark_round, rotate
from workloads.scale import progress

N = 65536
COUNT = 4096
WIDTH = 256
ROUNDS = 6
GETS = 512
RANGES = 16
SPAN = 64
ENGINES = ("pg", "mysql", "rocks")
BATCHES = (1, 64)


def key_bytes(k):
    return k.to_bytes(8, "big")


def payload(k, generation):
    return Random(generation*N+k).randbytes(WIDTH)


def operations(generation):
    rng = Random(29_000 + generation)
    puts = [(k, payload(k, generation)) for k in rng.sample(range(1, N+1), COUNT)]
    gets = rng.sample(range(1, N+1), GETS)
    starts = rng.sample(range(1, N+2-SPAN), RANGES)
    return puts, gets, starts


class SQL:
    def __init__(self, stack, driver, name, initial):
        db = driver(stack, name, False)
        self.db, self.table = db, name
        self.name = db.name
        self.settings = db.settings
        self.pg = db.name == "pg"
        if self.pg:
            check(db.read("SELECT current_setting('fsync'),current_setting('synchronous_commit')"),
                  [("on", "on")])
        else:
            check(db.read("SELECT @@innodb_flush_log_at_trx_commit,@@sync_binlog,@@log_bin"), [(1, 1, 1)])
            db.cur.execute("SET SESSION information_schema_stats_expiry=0")
        typ = "BYTEA" if self.pg else "VARBINARY(256)"
        db.cur.execute(f"CREATE TABLE {name} (k BIGINT PRIMARY KEY, v {typ} NOT NULL){db.suffix}")
        db.con.commit()
        stack.callback(self.cleanup)
        for start in range(1, N+1, 1024):
            block = list(enumerate(initial[start:start+1024], start))
            db.cur.executemany(f"INSERT INTO {name} (k,v) VALUES (%s,%s)", block)
            db.con.commit()
        if not self.pg:
            db.read(f"ANALYZE TABLE {name}")
        else:
            db.cur.execute(f"ANALYZE {name}")
        db.con.commit()
        self.update = f"UPDATE {name} SET v=%s WHERE k=%s"
        self.lookup_sql = f"SELECT v FROM {name} WHERE k=%s"
        self.range_sql = f"SELECT v FROM {name} WHERE k BETWEEN %s AND %s ORDER BY k"
        self.plans = [db.plan(f"SELECT v FROM {name} WHERE k=12345"),
                      db.plan(f"SELECT v FROM {name} WHERE k BETWEEN 12345 AND 12408 ORDER BY k")]
        db.con.commit()

    def cleanup(self):
        self.db.con.rollback()
        self.db.cur.execute(f"DROP TABLE {self.table}")
        self.db.con.commit()

    def verify(self, expected):
        for start in range(1, N+1, 2048):
            rows = self.db.read(f"SELECT k,v FROM {self.table} WHERE k BETWEEN {start} AND {start+2047} ORDER BY k")
            check(len(rows), 2048)
            for k, (got, value) in enumerate(rows, start):
                check((got, bytes(value)), (k, expected[k]))
        check(self.db.read(f"SELECT COUNT(*) FROM {self.table}"), [(N,)])
        self.db.con.commit()
        return N

    def capacity(self):
        if self.pg:
            val = self.db.read(f"SELECT pg_total_relation_size('{self.table}')")[0][0]
        else:
            val = self.db.read("SELECT data_length+index_length FROM information_schema.tables "
                               f"WHERE table_schema='lab' AND table_name='{self.table}'")[0][0]
        self.db.con.commit()
        return int(val)

    def counter(self):
        if self.pg:
            log = self.db.read("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')")[0][0]
        else:
            log = self.db.read("SHOW GLOBAL STATUS LIKE 'Innodb_os_log_written'")[0][1]
        self.db.con.commit()
        return dict(log=int(log))

    def io(self, point):
        self.db.con.commit()
        if point == "after" and self.pg:
            self.db.con.autocommit = True
            try:
                self.db.cur.execute("CHECKPOINT")
            finally:
                self.db.con.autocommit = False
        progress("lab-io", self.name, point, self.table)
        return int(sys.stdin.readline())

    def put(self, block):
        for k, val in block:
            self.db.cur.execute(self.update, (val, k))
            check(self.db.cur.rowcount, 1)
        self.db.con.commit()

    def lookup(self, k):
        self.db.cur.execute(self.lookup_sql, (k,))
        return bytes(self.db.cur.fetchone()[0])

    def scan(self, k):
        self.db.cur.execute(self.range_sql, (k, k+SPAN-1))
        return [bytes(v) for v, in self.db.cur.fetchall()]


class Rocks:
    name = "rocks"
    plans = []

    def __init__(self, stack, folder, initial):
        from rocksdict import Rdict, Options, WriteOptions, WriteBatch, DBCompressionType
        self.opts = Options(raw_mode=True)
        self.opts.create_if_missing(True)
        self.opts.enable_statistics()
        self.opts.set_write_buffer_size(4 * 1024**2)
        self.opts.set_compression_type(DBCompressionType.none())
        self.opts.set_max_background_jobs(2)
        self.sync = WriteOptions()
        self.sync.sync = True
        self.sync.disable_wal = False
        self.batch = WriteBatch
        self.db = Rdict(str(folder), options=self.opts)
        stack.callback(self.db.close)
        for start in range(1, N+1, 1024):
            self.put(list(enumerate(initial[start:start+1024], start)))
        self.db.flush()
        self.db.compact_range(None, None)
        banner = re.search(r"RocksDB version: ([\d.]+)", (folder/"LOG").read_text())[1]
        self.settings = dict(version=banner, rocksdict=version("rocksdict"), sync=True, wal=True,
                             compression="none", write_buffer=4*1024**2, max_background_jobs=2)

    def io(self, point):
        if point == "after":
            self.db.flush()
            until = time.monotonic() + 90
            while any(self.db.property_int_value("rocksdb."+k)
                      for k in ("num-running-compactions", "compaction-pending", "num-running-flushes")):
                if time.monotonic() > until:
                    raise TimeoutError("compaction")
                time.sleep(.01)
        raw = Path("/sys/fs/cgroup/io.stat").read_text()
        values = [int(n) for n in re.findall(r"\bwbytes=(\d+)", raw)]
        if not values:
            raise ValueError("missing client I/O accounting")
        return sum(values)

    def counter(self):
        stats = dict(re.findall(r"rocksdb\.([a-z.]+) COUNT : (\d+)", self.opts.get_statistics()))
        return dict(log=int(stats["wal.bytes"]), syncs=int(stats["wal.synced"]),
                    compaction=int(stats["compact.write.bytes"]), flush=int(stats["flush.write.bytes"]))

    def capacity(self):
        return sum(v["size"] for v in self.db.live_files())

    def verify(self, expected):
        count = 0
        for count, (key, val) in enumerate(self.db.items(), 1):
            check((key, val), (key_bytes(count), expected[count]))
        check(count, N)
        return count

    def put(self, block):
        if len(block) == 1:
            self.db.put(key_bytes(block[0][0]), block[0][1], self.sync)
        else:
            batch = self.batch(raw_mode=True)
            for k, val in block:
                batch.put(key_bytes(k), val)
            self.db.write(batch, self.sync)

    def lookup(self, k):
        return self.db.get(key_bytes(k))

    def scan(self, k):
        it = self.db.iter()
        it.seek(key_bytes(k))
        result = []
        for _ in range(SPAN):
            result.append(it.value())
            it.next()
        return result


def measure(db, batch, puts, gets, ranges, expected):
    tasks = [puts[i:i+batch] for i in range(0, COUNT, batch)]
    before = db.counter()
    w0 = db.io("before")
    writes = []
    start = time.perf_counter_ns()
    for block in tasks:
        begin = time.perf_counter_ns()
        db.put(block)
        writes.append(time.perf_counter_ns()-begin)
    duration = time.perf_counter_ns()-start
    w1 = db.io("after")
    after = db.counter()
    delta = {k: after[k]-v for k, v in before.items()}
    if min(delta.values()) < 0 or w1 <= w0 or delta["log"] <= 0:
        raise ValueError((db.name, w0, w1, delta))
    if db.name == "rocks":
        check(delta["syncs"], len(tasks))
    read, scan = [], []
    for k in gets:
        begin = time.perf_counter_ns()
        got = db.lookup(k)
        read.append(time.perf_counter_ns()-begin)
        check(got, expected[k])
    for k in ranges:
        begin = time.perf_counter_ns()
        got = db.scan(k)
        scan.append(time.perf_counter_ns()-begin)
        check(got, expected[k:k+SPAN])
    return dict(elapsed_ns=duration, latency_ns=writes, get_ns=read, range_ns=scan,
                io_bytes=w1-w0, counters=delta, capacity=db.capacity())


def run(reverse=False):
    from drivers.postgresql import PostgreSQL
    from drivers.mysql import MySQL
    name = "nxk_" + secrets.token_hex(6)
    expected = [None]+[payload(k, 0) for k in range(1, N+1)]
    out = dict(mode="writecost", rounds=ROUNDS, warmup=1, rows=N, count=COUNT, width=WIDTH,
               reverse=reverse, engines={})
    with tempfile.TemporaryDirectory(dir="/data") as tmp, ExitStack() as stack:
        engines = dict(pg=SQL(stack, PostgreSQL, name, expected),
                       mysql=SQL(stack, MySQL, name, expected),
                       rocks=Rocks(stack, Path(tmp)/"test", expected))
        for key, db in engines.items():
            db.io("after")
            out["engines"][key] = dict(settings=db.settings, plans=db.plans, samples={"1": [], "64": []},
                                       before=db.verify(expected), initial_size=db.capacity())
            progress(key, "prepared")
        generation = 0
        for i in range(-1, ROUNDS):
            mark_round(i)
            for batch in rotate(BATCHES, i + int(reverse)):
                generation += 1
                puts, gets, ranges = operations(generation)
                for k, v in puts:
                    expected[k] = v
                for key in rotate(ENGINES, i):
                    db = engines[key]
                    record = measure(db, batch, puts, gets, ranges, expected)
                    if i >= 0:
                        out["engines"][key]["samples"][str(batch)].append(record)
                    progress(key, batch, record["io_bytes"])
        mark_round(ROUNDS)
        for key, db in engines.items():
            out["engines"][key]["after"] = db.verify(expected)
    return out


if __name__ == "__main__":
    print(json.dumps(run(sys.argv[1:] == ["reverse"]), default=str))
