"""Single-client mixed traffic, memory sampling, abrupt stops and restart checks."""
import argparse
import ctypes as C
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now, time_ns, sleep

from tests.fixtures import cluster
from benchmarks.workloads.article_regression import SIZES, load, Native, pg_copy, sql_query, row, pack, require
from research.experiments.article_session import OUT, Pg, Session, build_session
from tests.concurrency.check_transactions import block
from tools.reporting.report_tree_wal import stats

proc = C.CDLL("/usr/lib/libproc.dylib")


def memory(pid, master):
    pids = {pid}
    if master:
        children = (C.c_int*256)()
        n = proc.proc_listchildpids(master, children, C.sizeof(children))
        require(0 < n < 256, ("PG children", n))
        pids.update(children[:n])
        pids.add(master)
        require(pid in children[:n], (pid, children[:n]))
    rss = footprint = 0
    for child in pids:
        # Darwin rusage_info_v2 has a 16-byte UUID before the counters.
        buf = (C.c_uint64*20)()
        require(proc.proc_pid_rusage(child, 2, C.byref(buf)) == 0, ("rusage", child))
        rss += buf[8]
        footprint += buf[9]
        if child == pid:
            worker = buf[8]
    return dict(rss=rss, footprint=footprint, worker_rss=worker, processes=len(pids))


def operation(j, n):
    # Visit every thousandth ID; alternate between that ID and a spare.
    cycle, slot = divmod(j, n//1000)
    key = (slot+1)*1000
    add, delete = n+slot+1, key
    if cycle%2:
        add, delete = delete, add
    body = struct.pack(">I", j)+b"x"*508
    return ((add, 1, j%97, j, body), (key-1, (j//3)%2, (j+5)%97, j+1, body), delete), (key-999, min(n, key+1000))


def audit(nx, db, n, rounds, model, probe=None):
    # All IDs ever touched (including deleted IDs), actual binary contents.
    keys = sorted(model)
    want = pack(model[k] for k in keys if model[k] is not None)
    if nx is not None:
        query = pack((struct.pack(">I", k),)*2 for k in keys)
        v, out, _ = nx.view(b"\x04"+block(query))
        require(v[1] == rounds and out == want, ("Naxus audit", rounds))
    sql = sql_query(1, n+n//1000, 2).split(" ORDER BY")[0]
    actual = pg_copy(db, sql+" AND id IN ("+",".join(map(str, keys))+") ORDER BY id")
    if probe:
        probe()
    require(actual == want and int(db.sql("SELECT count(*) FROM articles")) == n,
            ("PG audit", rounds))


def measure(conn, master, n, start, rounds, warm):
    data, mem = [], []
    before = time_ns()-now()
    t = now()
    for j in range(start, start+rounds):
        if (j-start)%500 == 0:
            mem.append(dict(step=j, **memory(conn.pid, master)))
        if j == start+warm:
            t = now()
        args, bounds = operation(j, n)
        w = conn.write(*args)
        r, result = conn.query(*bounds)
        if j >= start+warm:
            data.append((w,r))
        yield result
    elapsed = now()-t
    require(abs(time_ns()-now()-before) < 2_000_000_000, "sleep during measurement")
    mem.append(dict(step=start+rounds, **memory(conn.pid, master)))
    yield dict(samples=data, memory=mem, elapsed=elapsed)


def restart_pg(db, bounds):
    db.ctl("-m","immediate","stop")
    # Poll the private log rather than generating connection errors during redo.
    with db.log.open("rb") as log:
        log.seek(0, 2)
        t = now()
        db.ctl("-W","start")
        buf = bytearray()
        while b"ready to accept connections" not in buf:
            if now()-t > 120_000_000_000:
                raise TimeoutError(buf[-1000:])
            sleep(.001)
            buf.extend(log.read())
        fresh = Pg(db)
        try:
            _, data = fresh.query(*bounds)
            elapsed = now()-t
        finally:
            fresh.close()
    return elapsed, data, [s for s in buf.decode().splitlines()
                           if "redo done" in s or "checkpoint complete" in s]


def trial(db, nx, n, rounds, epochs):
    load(db, nx, n, True)
    print(n, "loaded", flush=True)
    model, records = {}, []
    for epoch in range(epochs):
        start = epoch*rounds
        warm = min(500, rounds//10)
        db.sql("CHECKPOINT")
        master = int((db.pg/"postmaster.pid").read_text().splitlines()[0])
        record = {}
        expected = []
        for j in range(start,start+rounds):
            (add,change,delete), bounds = operation(j,n)
            model[add[0]], model[change[0]], model[delete] = row(*add), row(*change), None
        bounds = (add[0], add[0])
        for name in (("pg","nx") if epoch%2 else ("nx","pg")):
            c = Pg(db) if name == "pg" else Session(nx.root)
            try:
                it = measure(c, master if name=="pg" else None, n, start, rounds, warm)
                replies = [next(it) for _ in range(rounds)]
                record[name] = next(it)
                if expected:
                    require(replies == expected, ("query mismatch", epoch, name))
                else:
                    expected = replies
                print(n, epoch, name, record[name]["elapsed"]/1e9, flush=True)
                if name == "nx":
                    version = c.version
                    require(version[1] == start+rounds, version)
                    # Kill the private process after its last acknowledged query.
                    c.kill()
                    t = now()
                    fresh = Session(nx.root)
                    try:
                        _, data = fresh.query(*bounds)
                        restart = now()-t
                        require(fresh.version == version, fresh.version)
                    finally:
                        fresh.kill()
                else:
                    restart, data, record[name]["log"] = restart_pg(db, bounds)
                require(data == pack([row(*add)]), "first read after restart")
                record[name]["restart"] = restart
            finally:
                if name == "pg":
                    c.close()
                elif c.p.poll() is None:
                    c.kill()
        audit(nx, db, n, start+rounds, model)
        records.append(record)
        (OUT/f"checked-{n}-{rounds}-{epochs}.json").write_text(json.dumps(records)+"\n")
        print(n, epoch, "audit OK", flush=True)
    return records


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    parser.add_argument("--rounds",type=int,default=30000)
    parser.add_argument("--epochs",type=int,default=4)
    args = parser.parse_args()
    require(args.rounds >= 10 and args.epochs >= 1, args)
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    build_session()
    failed = []
    for n in args.sizes:
        with cluster.cluster() as db, TemporaryDirectory() as root:
            print(db.sql("SELECT version(),current_setting('shared_buffers')"),flush=True)
            require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                           "current_setting('full_page_writes'),current_setting('wal_sync_method')") ==
                    "on|on|on|fsync", "PG durability")
            records = trial(db, Native(Path(root)), n, args.rounds, args.epochs)
        for pos, op in enumerate(("transaction","query")):
            a,b = [stats(x[pos] for d in records for x in d[k]["samples"]) for k in ("nx","pg")]
            print(n,op,a,b,flush=True)
            for metric in ("median_ms","p95_ms","p99_ms"):
                if a[metric] > b[metric]:
                    failed.append((n,op,metric))
    if failed:
        raise SystemExit(f"slower samples: {failed}")


if __name__=="__main__":
    main()
