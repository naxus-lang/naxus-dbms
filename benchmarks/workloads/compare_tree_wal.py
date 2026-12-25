"""Paired persistent index WAL, direct publication and local PostgreSQL."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import subprocess as sp

from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare import EXE, HEADER, SIZES
from benchmarks.workloads.compare_edits import (BATCH, OPS, ROOT, ROW_SIZE, SERIES, WIRE, base, continuous,
                           native, payload, postgres, sql_for, verify_keys, wire)
from research.wal.wal_probe import snapshot, delta


def check(condition, detail):
    if not condition:
        raise ValueError(detail)


class Client:
    def __init__(self, process, output):
        self.p = process
        self.output = output
        self.jobs = []
        self.initial = self.reply()

    def reply(self):
        while True:
            line = self.p.stderr.readline()
            if not line:
                raise RuntimeError(("wal process", self.p.poll()))
            msg = json.loads(line)
            if "cut" not in msg:
                return msg
            self.jobs.append(msg)

    def request(self, mode):
        self.p.stdin.write(bytes([mode]))
        self.p.stdin.flush()
        msg = self.reply()
        check(msg["mode"] == mode, msg)
        return msg

    def select(self, want):
        at = self.output.stat().st_size
        m = self.request(4)
        with self.output.open("rb") as f:
            f.seek(at)
            check(f.read() == want, ("select",m))
        return m


@contextmanager
def client(d, output, command="wal", exe=EXE, env=None):
    with output.open("wb") as stream, sp.Popen(
            [exe,command],cwd=d,env=env,stdin=sp.PIPE,stderr=sp.PIPE,stdout=stream) as p:
        try:
            c = Client(p,output)
            yield c
            p.stdin.close()
            for line in p.stderr:
                msg = json.loads(line)
                check("cut" in msg, msg)
                c.jobs.append(msg)
            check(p.wait(timeout=120)==0, "close")
        finally:
            if p.poll() is None:
                p.kill()


def verify_stream(src, output, changes):
    # Base key 2*i occupies frame i-1. Insertions precede that frame.
    with src.open("rb") as orig, output.open("rb") as actual:
        def take(size):
            check(size>=0, size)
            while size:
                n = min(size,1024*1024)
                chunk = orig.read(n)
                check(len(chunk)==n and chunk == actual.read(n), ("base",orig.tell()))
                size -= n
        for key,value in sorted(changes.items()):
            take(len(HEADER)+((key-1)//2)*ROW_SIZE-orig.tell())
            if key%2==0:
                orig.seek(ROW_SIZE,1)
            if value:
                expected = WIRE.pack(2,8,key,len(value))+value
                check(actual.read(len(expected))==expected, ("changed",key))
        take(src.stat().st_size-orig.tell())
        check(not actual.read(1), "trailing data")


def prepare_pg(db, src):
    db.sql("ALTER SYSTEM SET track_io_timing = on")
    db.sql("ALTER SYSTEM SET track_wal_io_timing = on")
    db.ctl("-m","fast","restart")
    db.sql("BEGIN; CREATE TABLE kv(k bytea NOT NULL, v bytea NOT NULL); "
           f"COPY kv FROM '{src}' (FORMAT binary); ALTER TABLE kv ADD PRIMARY KEY(k); COMMIT;")
    db.sql("CREATE UNLOGGED TABLE edits(k bytea,v bytea); "
           "CREATE UNLOGGED TABLE probes(k bytea,hi bytea); ANALYZE kv")
    db.sql("CHECKPOINT")
    settings = db.sql("SELECT version(), current_setting('fsync'),current_setting('wal_sync_method'),"
                      "current_setting('synchronous_commit'),current_setting('full_page_writes'),"
                      "current_setting('track_wal_io_timing')")
    check(settings.endswith("|on|fsync|on|on|on"),settings)
    return settings


def trial(db, n, run):
    d = db.root
    direct = d/"direct"
    direct.mkdir()
    src, batch, output, result = [d/k for k in ("base","batch","verify","stream")]
    print("start", n, run, flush=True)
    base(src,n)
    settings = prepare_pg(db,src)
    initial = native(d,"load-split",src,output)
    for file in [d/"tree.nxb",*d.glob("nodes.*")]:
        sp.run(["/bin/cp","-c",file,direct/file.name],check=True)
    output.unlink()
    print("loaded", n, run, initial["levels"], flush=True)
    records = []
    changes = {}
    count = n
    pg_size = "SELECT pg_total_relation_size('kv')"
    meta = dict(rows=n, run=run, pg=settings, initial=initial, pg_before=int(db.sql(pg_size)),
                plans={}, samples=records)
    start_io = snapshot(db)
    with client(d,result) as c:
        check(c.initial["replayed"]==0, c.initial)
        for j,op in enumerate(OPS):
            if op!="insert":
                meta["plans"][op] = db.sql("EXPLAIN (COSTS OFF) "+sql_for(op))
            for i,_,keys in continuous(n,op,run+j*100):
                changed = payload(op,keys)[1]
                changes.update(changed)
                batch.write_bytes(wire(changed))
                count += {"insert":BATCH,"update":0,"delete":-BATCH}[op]
                order = ["wal","direct","pg"]
                if run==2:
                    order.reverse()
                shift = (i+j)%3
                order = order[shift:]+order[:shift]
                entry = dict(op=op, seq=i+1, order=order)
                for engine in order:
                    if engine=="wal":
                        m = c.request(6+j)
                    elif engine=="direct":
                        m = native(direct,op,batch,output)
                        output.unlink()
                    else:
                        m = postgres(db,op,batch)
                    if engine!="pg":
                        check(m["rows"]==count, m)
                    entry[engine] = m
                check(entry["wal"]["size"]+32==entry["direct"]["bytes"],entry)
                # Query the complete batch by key on all three engines.
                wanted = [] if op=="delete" else sorted(changed)
                verify_keys(db,True,output,keys,wanted)
                (d/"requests").replace(batch)
                expected = wire(wanted)
                entry["check"] = c.select(expected)
                native(direct,"select",batch,output)
                check(output.read_bytes()==expected,"direct select")
                output.unlink()
                records.append(entry)
            print("checked",n,run,op,count,flush=True)
        meta["remaining"] = records[-1]["wal"]["pending"]
        # EOF joins a launched cut, leaving the active suffix to replay.
    meta["cuts"] = c.jobs
    meta["wal_before_replay"] = sum(p.stat().st_size for p in (d/"wal.d").iterdir())
    meta["pg_after"] = int(db.sql(pg_size))
    before_cp = snapshot(db)
    meta["pg_io"] = delta(start_io,before_cp)
    meta["pg_checkpoint"] = db.timed("CHECKPOINT;")
    meta["pg_checkpoint_io"] = delta(before_cp,snapshot(db))
    db.ctl("-m","fast","restart")
    meta["final"] = count
    with client(d,result) as c:
        meta["open"] = c.initial
        check(bool(c.initial["replayed"])==bool(meta["remaining"]), c.initial)
        meta["scan"] = c.request(3)
        meta["checkpoint"] = c.request(9)
    meta["final_cuts"] = c.jobs
    check(meta["scan"]["rows"]==count,meta["scan"])
    verify_stream(src,result,changes)
    result.unlink()
    with client(d,result) as c:
        meta["clean"] = c.initial
        check(c.initial["replayed"]==0,c.initial)
        c.request(3)
    verify_stream(src,result,changes)
    result.unlink()
    db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{result}' (FORMAT binary)")
    verify_stream(src,result,changes)
    result.unlink()
    # Equal on-disk node files also check every superseded direct root.
    a, = d.glob("nodes.*")
    b, = direct.glob("nodes.*")
    sp.run(["cmp",a,b],check=True)
    sp.run(["cmp",d/"tree.nxb",direct/"tree.nxb"],check=True)
    check(len(records)==SERIES*3, len(records))
    check(a.stat().st_size+32==initial["bytes"]+sum(e["wal"]["growth"] for e in records),"size")
    print("verified", n, run, count, flush=True)
    return meta


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--runs",type=int,nargs="+",choices=(1,2),default=(1,2))
    p.add_argument("--out",type=Path,default=ROOT/"out/tree-wal")
    args = p.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    for size in args.sizes:
        for run in args.runs:
            with cluster() as db:
                record = trial(db,size,run)
                (args.out/f"{size}-{run}.json").write_text(json.dumps(record)+"\n")
