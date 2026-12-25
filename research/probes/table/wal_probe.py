"""Paired foreground and background WAL builds, rotated with PostgreSQL."""
import argparse
from contextlib import contextmanager, ExitStack, nullcontext
import csv
import json
from pathlib import Path
import re
import select
import subprocess as sp
from time import perf_counter_ns
from tempfile import TemporaryDirectory

from check import ROOT, eq, fields, keys, build as compile_table
from check_snapshots import test_binary
from check_wal import client, fixture
from compare import SIZES, cluster, setup, statement
from mutation_probe import workload, sql_for, verify_sql, OPS
from public_probe import rotate, LAYOUTS

PRIOR = "53ba8db0b81e4013b952393a2a26876efe153ff2"
NATIVE = (*LAYOUTS, "prior_row", "prior_column")
ENGINES = (*NATIVE, "pg")


@contextmanager
def previous_binary(sdk):
    with TemporaryDirectory() as temp:
        project = Path(temp)
        (project/"src").mkdir()
        for f in ("naxus.toml","io.c","publish.h","wal.h","src/io.nx","src/main.nx"):
            data = sp.check_output(["git","show",f"{PRIOR}:probes/table/{f}"],cwd=ROOT)
            (project/f).write_bytes(data)
        compile_table(sdk,project)
        yield project/"out/release/table-probe"


TASKS = {"public": 2, "span": 4, "points": 5}
SEEDS = 16


@contextmanager
def session(db):
    args = [db.bin/"psql", "-X", "-At", "-v", "ON_ERROR_STOP=1", "-h", db.root,
            "-p", "55439", "-d", "postgres", "-U", "nxbench"]
    with sp.Popen(args, env=db.env, stdin=sp.PIPE, stdout=sp.PIPE, text=True) as proc:
        def query(sql):
            print(sql+";", file=proc.stdin, flush=True)
            reply = proc.stdout.readline()
            if not reply:
                raise RuntimeError(sql[:100])
            return reply.strip()
        try:
            yield proc, query
        finally:
            proc.stdin.close()
            eq(proc.wait(timeout=60), 0)


def prepare(pg, n):
    for task in TASKS:
        for k in range(1 if task == "public" else SEEDS):
            sql = statement(n, task, seed(n,k))
            eq(pg(f"prepare {task}{k} as {sql}"), "PREPARE")


def seed(n, k):
    return (k*593927 + 177) % n


def answer(n, state, public, task, value):
    if task == "public":
        return sum(state.get(i, (1,i%97))[1] for i in public)
    first = value % (n-999)+1
    ids = keys(n,value) if task == "points" else range(first,first+1000)
    total = 0
    for i in ids:
        flag, score = state.get(i, (int(i%1000==0), i%97))
        if flag != 2:
            total += score if task == "span" else i+flag+score+sum(fields(i)[3:])
    return total


def event(phase, task, trial, engine, ns, client_ns, result, pos=0, flush=0):
    return dict(phase=phase, op=task, trial=trial, engine=engine, ns=ns, client_ns=client_ns,
                result=result, position=pos, auto_flush_ns=flush, start_ns="", overlapping=0)


def reads(rows, pg, clients, phase, n, state, public, rounds, current=None):
    for task in TASKS if current is None else ["public"]:
        names = (*clients,"pg")
        trials = range(-SEEDS, rounds) if current is None else [current]
        for trial in trials:
            k = 0 if task == "public" else trial % SEEDS
            value = seed(n,k)
            want = answer(n, state, public, task, value)
            command = 2 if task == "public" else value*10+TASKS[task]
            for pos, name in enumerate(rotate(names, trial)):
                if name == "pg":
                    sql = f"execute {task}{k}"
                    start = perf_counter_ns()
                    result = int(pg(sql))
                    elapsed = perf_counter_ns()-start
                    ns = ""
                else:
                    c = clients[name]
                    start = perf_counter_ns()
                    ns, (result,), _ = c.call(command)
                    elapsed = perf_counter_ns()-start
                eq(result, want)
                rows.append(event(phase, task, trial, name, ns, elapsed, result, pos))


def checkpoint_native(rows, c, name, want):
    # Keep only reads whose entire internal execution fell inside the worker.
    t = perf_counter_ns()
    c.call(3)
    pending = []
    while True:
        start = perf_counter_ns()
        ns, (value,finished), at = c.call(12)
        elapsed = perf_counter_ns()-start
        eq(value, want)
        pending.append((ns,at,elapsed))
        if finished:
            break
    join_ns, (begin,end,size), _ = c.call(6)
    for trial,(ns,at,elapsed) in enumerate(pending):
        if at >= begin and at+ns <= end:
            rows.append(event("overlap", "public", trial, name, ns, elapsed, want))
    stats = c.stats()
    eq(stats["dirty"], 0)
    eq(stats["wal_bytes"], 0)
    return dict(worker_ns=end-begin, join_ns=join_ns, image_bytes=size,
                wall_with_reads_ns=perf_counter_ns()-t, stats=stats,
                details=c.details() if name in LAYOUTS else {})


def checkpoint_pg(rows, db, pg, want):
    # A second session issues CHECKPOINT. Surround each timed query with
    # observations of the command in pg_stat_activity. Exclude both edges.
    with session(db) as (writer, control):
        pid = int(control("select pg_backend_pid()"))
        active = ("select count(*) from pg_stat_activity where state='active' "
                  f"and pid={pid} and query like '/*walcheckpoint*/%'")
        print("/*walcheckpoint*/ checkpoint;", file=writer.stdin, flush=True)
        k = 0
        while not select.select([writer.stdout], [], [], 0)[0]:
            if pg(active) == "0":
                continue
            start = perf_counter_ns()
            value = int(pg("/*during*/ execute public0"))
            ns = perf_counter_ns()-start
            eq(value, want)
            if pg(active) == "1":
                rows.append(event("overlap","public",k,"pg","",ns,value))
                k += 1
        eq(writer.stdout.readline().strip(), "CHECKPOINT")
    times = durations(db, "walcheckpoint")
    eq(len(times), 1)
    return times[0]


def durations(db, tag):
    return [round(float(t)*1e6) for t in re.findall(
        r"duration:\s*([\d.]+) ms\s+statement: /\*"+tag+r"\*/", db.log.read_text())]


def edits(rows, pg, clients, n, rounds):
    meta = {}
    prev = {e:0 for e in clients}
    history = {e:[] for e in LAYOUTS}
    def observe(e,c):
        info = c.details()
        if info["end"] and (not history[e] or history[e][-1]["end"] != info["end"]):
            history[e].append(info)
        return info
    for trial, op, changes, state, public in workload(n,rounds):
        sql = "/*waledit*/ "+sql_for(op, changes)
        for pos, name in enumerate(rotate((*clients,"pg"), trial+OPS.index(op)*2)):
            flush = 0
            if name == "pg":
                tag = pg(sql)
                eq(tag, ("DELETE" if op == "delete" else "UPDATE")+" 32")
                ns = ""
            else:
                c = clients[name]
                ns = c.edit(changes)
                elapsed = observe(name,c)["wait_ns"] if name in LAYOUTS else c.stats()["flush_ns"]
                flush = elapsed-prev[name]
                prev[name] = elapsed
            rows.append(event("edit", op, trial, name, ns, "", 32, pos, flush))
            if name != "pg":
                rows[-1]["start_ns"] = c.edit_start
        reads(rows,pg,clients,"mixed",n,state,public,rounds,
              current=trial*3+OPS.index(op))
        if op == "delete" and trial >= 0 and trial % 40 == 39:
            print("round", n, trial+1, flush=True)
    for e,c in clients.items():
        if e in LAYOUTS:
            c.call(18)  # join an outstanding worker, without starting another one
        meta[e] = c.stats()
        if e in LAYOUTS:
            meta[e]["details"] = observe(e,c)
            meta[e]["history"] = history[e]
            eq(len(history[e]),meta[e]["checkpoints"])
            for row in rows:
                if row["phase"]!="edit" or row["engine"]!=e:
                    continue
                a = row["start_ns"]
                row["overlapping"] = int(any(h["begin"] < a+row["ns"] and h["end"] > a
                                             for h in history[e]))
        eq(meta[e]["seq"], (rounds+2)*3)
    return state, public, meta


def measure(exe, prior, n, rounds, out, reverse, trace=False):
    print("start", n, flush=True)
    rows = []
    native = NATIVE if prior else LAYOUTS
    if reverse:
        native = native[::-1]
    meta = {"n":n, "rounds":rounds, "native":native,"prior":PRIOR if prior else None}
    with cluster() as db, ExitStack() as stack:
        root = db.root
        setup(db.sql, "pg", n, 1)
        db.sql("drop index article_stats")
        db.sql("create index article_public on articles(id) include(score) where published=1")
        db.sql("analyze articles")
        db.sql("checkpoint")
        meta["pg"] = db.sql("select version(),current_setting('fsync'),"
                            "current_setting('synchronous_commit'),current_setting('wal_sync_method'),"
                            "current_setting('full_page_writes')")
        print("pg ready", n, flush=True)
        for name in LAYOUTS:
            fixture(exe, root/name, n, name=="column")
            if prior:
                base = root/("prior_"+name)
                base.mkdir()
                sp.run(["/bin/cp","-c",root/name/"table.bin",base/"table.bin"],check=True)
        print("tables ready", n, flush=True)
        _, pg = stack.enter_context(session(db))
        prepare(pg,n)
        def clients_for(group):
            return {e:group.enter_context(client(exe if e in LAYOUTS else prior,root/e))
                    for e in native}
        def plan():
            return json.loads(db.sql("explain (analyze, buffers, timing off, format json) "
                                     +statement(n,"public",0)))
        meta["initial_plan"] = plan()
        with ExitStack() as group:
            clients = clients_for(group)
            reads(rows, pg, clients, "initial", n, {}, set(range(1000,n+1,1000)),rounds)
            lsn = pg("select pg_current_wal_insert_lsn()")
            state, public, meta["edits"] = edits(rows, pg, clients, n, rounds)
            meta["pg_wal_bytes"] = int(pg(f"select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{lsn}')"))
            updates = [x for x in rows if x["engine"] == "pg" and x["phase"] == "edit"]
            for row, ns in zip(updates, durations(db,"waledit"), strict=True):
                row["ns"] = ns
            meta["after_plan"] = plan()
            meta["checked"] = dict(touched=len(state), deleted=sum(v[0]==2 for v in state.values()),
                                   public=len(public), total=answer(n,state,public,"public",0))
            print("updated", n, meta["checked"], flush=True)
            reads(rows, pg, clients, "updated", n, state, public, rounds)
            verify_sql(db,None,state,public,n)
            for c in clients.values():
                c.verify(state,public)
        print("validated", n, flush=True)
        with ExitStack() as group:
            clients = clients_for(group)
            meta["reopen"] = {e:c.initial for e,c in clients.items()}
            for e,c in clients.items():
                eq(c.initial["seq"],meta["edits"][e]["seq"])
                eq(c.initial["replayed"]*416,meta["edits"][e]["wal_bytes"])
                c.verify(state,public)
            total = meta["checked"]["total"]
            meta["flush"] = {e:checkpoint_native(rows,c,e,total) for e,c in clients.items()}
            meta["pg_checkpoint_ns"] = checkpoint_pg(rows,db,pg,total)
            reads(rows,pg,clients,"flushed",n,state,public,rounds)
        with ExitStack() as group:
            clients = clients_for(group)
            meta["clean"] = {e:c.initial for e,c in clients.items()}
            for e,c in clients.items():
                eq(c.initial["replayed"], 0)
                eq(c.initial["seq"],meta["edits"][e]["seq"])
                c.verify(state,public)
            reads(rows,pg,clients,"restart",n,state,public,rounds)
            # Isolate the effect of bringing PostgreSQL's visibility map
            # up to date, without changing any earlier query or commit.
            meta["vacuum_ns"] = db.timed("vacuum (analyze) articles")["ns"]
            meta["vacuum_plan"] = plan()
            reads(rows,pg,clients,"vacuum",n,state,public,rounds)
        if trace:
            for name in LAYOUTS:
                (out/f"{n}-{name}.trace").write_bytes((root/name/"trace.csv").read_bytes())
        eq(pg("select 1"), "1")
        # Preserve per-statement server time separately from local replies.
        logged = re.findall(r"duration:\s*([\d.]+) ms\s+statement: execute (public|span|points)\d+;",
                            db.log.read_text())
        selected = [x for x in rows if x["engine"]=="pg" and x["phase"] not in ("edit","overlap")]
        for row,(ms,task) in zip(selected, logged, strict=True):
            eq(row["op"], task)
            row["ns"] = round(float(ms)*1e6)
        with (out/f"{n}.csv").open("w",newline="") as f:
            w = csv.DictWriter(f, rows[0].keys())
            w.writeheader()
            w.writerows(rows)
        (out/f"{n}.json").write_text(json.dumps(meta,indent=2)+"\n")
        print("done", n, meta["edits"], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("sdk",type=Path)
    p.add_argument("--sizes",type=int,nargs="+",default=SIZES)
    p.add_argument("--rounds",type=int,default=120)
    p.add_argument("--trace", action="store_true")
    p.add_argument("--reverse",action="store_true")
    p.add_argument("--current-only",action="store_true")
    p.add_argument("--out",type=Path,default=ROOT/"out/background")
    a = p.parse_args()
    if not 1 <= a.rounds <= 120 or not set(a.sizes).issubset(SIZES):
        p.error("choose 1..120 rounds and standard sizes")
    a.out.mkdir(parents=True,exist_ok=True)
    baseline = nullcontext(None) if a.current_only else previous_binary(a.sdk)
    with test_binary(a.sdk,False,trace=a.trace) as build, baseline as prior:
        for size in a.sizes:
            measure(build/"release/table-probe",prior,size,a.rounds,a.out,a.reverse,a.trace)
