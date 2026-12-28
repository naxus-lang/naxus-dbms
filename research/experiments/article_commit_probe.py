"""Factorial trial of explicit commit paths in private copies of the native engine."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns, time_ns

from benchmarks.workloads.article_index_bench import (ROOT, STATEMENTS, Native, Pg, Session, audit, build_session,
                                 cluster, load_native, load_pg, measure, operation, require,
                                 row, stats, write)
from research.experiments.article_sync_probe import copy_files

OUT = ROOT/"out/article-commit"
SINGLE, INLINE, NAME = 1, 2, 4
ARMS = ("base", "single", "inline", "single+inline", "name", "single+name",
        "inline+name", "all", "pg")
OPS = ("insert", "update", "delete", "query", "compound", "query_after_compound")


def variant(edit, mask):
    group = "src/engine/transaction/group.h"
    wal = "src/engine/wal/tree-wal.h"
    if mask & SINGLE:
        # Place a one-operation envelope in the spare 9 bytes immediately before
        # wire. Keep the group checks, sequence, replay mode and CRC unchanged.
        edit(group, "    group = malloc(WIRE);", """    group = session==TX_APPLY ? wire-9 : malloc(WIRE);""")
        edit(group, "        n = receive_block(group,WIRE);", """        n = receive_block(group,WIRE);
        if (n<4) exit(2);
        if (session==TX_APPLY && unpack(group,4)!=1) {
            group = malloc(n);
            if (!group) exit(7);
            memcpy(group,wire-9,n);
        }""")
        edit(group, "    memcpy(wire,group+group_at,length);",
             "    if (group!=wire-9) memcpy(wire,group+group_at,length);")
        edit(group, "        if (group!=wire) memcpy(wire,group,length);",
             "        if (group!=wire) memmove(wire,group,length);")
        edit(group, "    free(group);", "    if (group!=wire-9) free(group);")
        guard = "\n#if defined(NX_EMBEDDED) || defined(NX_SQL)"
        edit(wal, "    if (mode == 6"+guard,
             "    if (mode == 6 || ((mode==TX_GROUP || mode==TX_APPEND) && group==wire-9)"+guard)
    if mask & INLINE:
        # The explicit writer would join immediately. Share the cut itself,
        # retaining the worker for elastic writes and recovery.
        edit(wal, "static void checkpoint(void) {", "static void run_checkpoint(int inline_cut) {")
        launch = "    if (pthread_create(&worker,NULL,write_cut,frozen)) exit(7);"
        edit(wal, launch, """    if (inline_cut) {
        write_cut(frozen);
        release_generation(frozen);
        frozen = NULL;
        return;
    }
"""+launch)
        edit(wal, "static void create_logs(void) {", """static void checkpoint(void) {
    run_checkpoint(0);
}

static void create_logs(void) {""")
        edit(group, "        checkpoint();\n        join_cut();", "        run_checkpoint(1);")
    if mask & NAME:
        # Always create a fresh inode. Never truncate, follow or unlink a
        # leftover file, including one left by a writer killed before rename.
        edit("src/platform/common/io.c", '''    memcpy(temp, ".bulk.XXXXXX", sizeof temp);
    int h = mkstemp(temp);''', '''    int h = -1;
    if (map && p) {
        memcpy(temp,".bulk.next",sizeof ".bulk.next");
        h = openat(dir,temp,O_RDWR|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
        if (h<0 && errno!=EEXIST) return 7;
    }
    if (h<0) {
        memcpy(temp,".bulk.XXXXXX",sizeof temp);
        h = mkstemp(temp);
    }''')


def compile_arms():
    OUT.mkdir(parents=True,exist_ok=True)
    for mask, name in enumerate(ARMS[:-1]):
        build_session(ROOT, OUT/name, lambda root, edit: variant(edit,mask))
        print("built",name,flush=True)


def block(c, n, start, rounds):
    before = time_ns()-perf_counter_ns()
    samples, replies = measure(c,n,start,rounds,0)
    result = []
    for j, single in enumerate(samples, start+rounds):
        args, bounds = operation(j,n)
        w = c.write(*args)
        r, data = c.query(*bounds)
        replies.append(data)
        result.append((*single,w,r))
    require(abs(time_ns()-perf_counter_ns()-before)<2_000_000_000, "sleep during block")
    return result, replies


def clone_table(seed, root):
    shutil.copytree(seed,root,copy_function=lambda src,dst:copy_files(Path(src),dst))


def run_blocks(db, roots, n, rounds, start, first, count, model, data, seed):
    with ExitStack() as stack:
        conns = {}
        for name,root in zip(ARMS[:-1],roots,strict=True):
            if seed is not None:
                clone_table(seed,root)
            conns[name] = Session(root,OUT/name)
            stack.callback(conns[name].kill)
        require(len({c.version for c in conns.values()})==1,"seed version")
        conns["pg"] = Pg(db,STATEMENTS)
        stack.callback(conns["pg"].close)
        if not start:
            db.sql("CHECKPOINT")
        print(n,"ready",first,flush=True)
        # Rotate every engine through every slot, then reverse the order.
        for b in range(first-1,first+count):
            k = b%len(ARMS)
            order = ARMS if b//len(ARMS)%2==0 else ARMS[::-1]
            size = rounds if b>=first else 50
            runs, expected = {}, None
            for name in order[k:]+order[:k]:
                runs[name], replies = block(conns[name],n,start,size)
                if expected is None:
                    expected = replies
                require(replies==expected,(name,b,"query mismatch"))
            if b>=first:
                data.append(runs)
            for j in range(start,start+size*2):
                (a,u,d),_ = operation(j,n)
                model[a[0]],model[u[0]],model[d] = row(*a),row(*u),None
            start += size*2
    return start


def trial(n, rounds, cycles, rotate):
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')") == "on|on|on|fsync|64MB","PG configuration")
        print(n,db.sql("SHOW server_version"),"loading",flush=True)
        seed = Path(tmp)/"seed"
        seed.mkdir()
        load_native(Native(seed),n)
        load_pg(db,n,True)
        model, data = {}, []
        roots = [Path(tmp)/name for name in ARMS[:-1]]
        # In the fixed trial open each table immediately after copying it.
        # Rotation prepares all directories before restarting the clients.
        if rotate:
            for root in roots:
                clone_table(seed,root)
        epochs = len(roots) if rotate else 1
        count = cycles*2*len(ARMS)//epochs
        start = 0
        for epoch in range(epochs):
            order = roots[epoch:]+roots[:epoch]
            start = run_blocks(db,order,n,rounds,start,epoch*count,count,model,data,
                               None if rotate else seed)
        for name in ARMS[:-1]:
            audit(Native(Path(tmp)/name),db,n,2*start,model)
        print(n,"audit OK",2*start,flush=True)
        return data


def metrics_for(n, data, names):
    rows = []
    for i,op in enumerate(OPS):
        for name in names:
            ms = stats(x[i] for runs in data for x in runs[name])
            slow = [sum(x[i]>=1_000_000 for x in runs[name]) for runs in data]
            rows.append(dict(rows=n,arm=name,op=op,samples=ms.pop("trials"),
                             **{k.replace("_ms","_us"):round(v*1000,4) for k,v in ms.items()},
                             at_least_1ms=sum(slow),first_five_blocks_1ms=sum(slow[:5])))
    return rows


def by_root(n, data):
    # Every arm visits every directory exactly once. Group by copy order
    # rather than by executable to expose cache or allocation asymmetries.
    names = ARMS[:-1]
    per_epoch = len(data)//len(names)
    routed = []
    for b,runs in enumerate(data):
        epoch = b//per_epoch
        routed.append({(i+epoch)%len(names)+1:runs[name] for i,name in enumerate(names)})
    for item in metrics_for(n,routed,range(1,len(names)+1)):
        yield dict(copy_order=item.pop("arm"),**item)


def summarize(n, data):
    effects = []
    for i,op in enumerate(OPS):
        # Pair within block and hold both other switches fixed. Do not
        # interpret differences between two pooled p99s as paired effects.
        for flag in (SINGLE,INLINE,NAME):
            diffs = []
            for runs in data:
                def center(m):
                    return median(x[i] for x in runs[ARMS[m]])
                diffs += [center(m|flag)-center(m) for m in range(8) if not m&flag]
            effects.append(dict(rows=n,op=op,flag=ARMS[flag],pairs=len(diffs),
                                shorter=sum(x<0 for x in diffs),median_delta_us=median(diffs)/1000))
    return metrics_for(n,data,ARMS),effects


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sizes",nargs="+",type=int,choices=(100000,1000000,10000000),
                   default=[100000,1000000,10000000])
    p.add_argument("--rounds",type=int,default=100)
    p.add_argument("--cycles",type=int,default=2)
    p.add_argument("--rotate",action="store_true",help="rotate all eight NX directories, restarting clients")
    p.add_argument("--report-only",action="store_true",help="recompute metrics from completed trials")
    p.add_argument("--require-pg",choices=ARMS[:-1],help="fail if this arm misses a PostgreSQL target")
    args = p.parse_args()
    if args.rotate:
        require(args.cycles%4==0,"use a multiple of four cycles to balance directories")
    prefix = "rotated-" if args.rotate else ""
    require(args.rounds>0 and args.cycles>0,"empty trial")
    if not args.report_only:
        compile_arms()
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    rows, pairs, roots = [], [], []
    for n in args.sizes:
        path = OUT/f"{prefix}{n}-{args.rounds}-{args.cycles}.json"
        if args.report_only:
            data = json.loads(path.read_text())
        else:
            data = trial(n,args.rounds,args.cycles,args.rotate)
            path.write_text(json.dumps(data)+"\n")
        require(len(data)==args.cycles*2*len(ARMS),"missing blocks")
        for runs in data:
            require(set(runs)==set(ARMS),"missing arm")
            for series in runs.values():
                require(len(series)==args.rounds and all(len(x)==len(OPS) and min(x)>0
                        for x in series),"bad samples")
        m,e = summarize(n,data)
        rows.extend(m)
        pairs.extend(e)
        if args.rotate:
            roots.extend(by_root(n,data))
    write(OUT/f"{prefix}operations.csv",rows)
    write(OUT/f"{prefix}effects.csv",pairs)
    if args.rotate:
        write(OUT/"rotated-roots.csv",roots)
    ref = {(x["rows"],x["op"]):x for x in rows if x["arm"]=="pg"}
    failed = []
    for name in ARMS[:-1]:
        misses = [(x["rows"],x["op"],k) for x in rows if x["arm"]==name
                  for k in ("median_us","p95_us","p99_us") if x[k]>ref[x["rows"],x["op"]][k]]
        print(name,"slower than PG",len(misses),"/",len(ref)*3)
        if name==args.require_pg:
            failed = misses
    if failed:
        raise SystemExit(f"{args.require_pg} slower than PostgreSQL: {failed}")


if __name__=="__main__":
    main()
