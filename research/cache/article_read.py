"""Warm a bounded public covering index and compare the same three connections."""
import argparse
import json
import os

from research.experiments.article_background import ROOT, Shared, SeparatePg, peers, build_session, require, cluster
from research.experiments.article_wal_probe import run, metrics_for, write

OUT = ROOT/"out/article-read"
ARMS = ("before","improved","pg")
MAX = 2147483647


def optimize(root,edit,workers=True,eager=False):
    # Preserve total cache budget, including row slots and their ordered directory.
    edit("src/engine/wal/wal-pages.h",'setting("NX_INDEX_MIB",64,512)*CHUNK;',
         'setting("NX_INDEX_MIB",64,512)*CHUNK;\n    budget = budget>17*CHUNK ? budget-17*CHUNK : 0;')
    h = "examples/articles/output.h"
    edit(h,"void bk_article_save(U score, U id, U n) {",
         'void bk_article_save(U score, U id, U n);\n#include "research/cache/public-cache.h"\n'
         'void bk_article_save(U score, U id, U n) {\n'
         '    if (cache_state==FILLING) public_change(id,ptr(36,0,n),n);')
    edit(h,"    article_bytes = 0;","    if (cache_state==FILLING) cache_state=COMPLETE;\n    article_bytes = 0;")
    edit("src/engine/index/io.nx","extern \"C\" function bk_article_enable",'''extern "C" function bk_public_range(): u64;
extern "C" function bk_public_put(bytes: u64): void;
extern "C" function bk_public_remove(): void;
extern "C" function bk_article_enable''')
    policy = "import { RowPolicy } from '../adapter/row-policy.nx';"
    edit("src/engine/select/tree-reader.nx",policy,"import { bk_public_range } from '../index/io.nx';\n"+policy)
    edit("src/engine/select/tree-reader.nx","        stats[3] = 1;\n        width = 4;", """        let cached = int(bk_public_range());
        if (cached > 0) {
          stats[2] = cached - 1;
          width = -1;
        } else {
          stats[3] = 1;
          width = 4;
        }""")
    for op in ("insert","update","delete"):
        name = f"src/engine/{op}/{op}-batch.nx"
        fn = "bk_public_remove" if op=="delete" else "bk_public_put"
        edit(name,policy,"import { "+fn+" } from '../index/io.nx';\n"+policy)
        edit(name,"      this.buf.move(35, pos, 0, 0, bytes);",
             "      if (articles) { "+fn+"("+("" if op=="delete" else "u64(bytes)")+"); }\n"
             "      this.buf.move(35, pos, 0, 0, bytes);")
    g = "src/engine/transaction/group.h"
    if workers:
        edit(g,"#include <poll.h>", "#include <poll.h>\n#define NX_READ_WORKERS\nstatic int visible;\n"
             "static void start_readers(struct pollfd *p);\nstatic void publish_public(void);")
        if eager:
            edit(g,"log_edit(group_crc);","log_edit(group_crc);\n        publish_public();")
            edit(g,"peers[i].events = POLLIN;", "peers[i].events = POLLIN;\n        start_readers(peers);")
        else:
            # Switch only between requests, after the full result was flushed.
            edit(g,"static int next;", "static int next, started;")
            edit(g,"    for (;;) {\n        if (poll(peers,3,-1)<0)", """    if (!started && visible) {
        start_readers(peers);
        started = 1;
    }
    for (;;) {
        if (poll(peers,3,-1)<0)""")
            edit(g,"log_edit(group_crc);","log_edit(group_crc);\n        if (visible) publish_public();")
        edit(h,"if (cache_state==FILLING) cache_state=COMPLETE;",
             "if (cache_state==FILLING) { cache_state=COMPLETE; publish_public(); }")
        return
    # Prefer queued readers but serve a ready writer after at most two.
    edit(g,"static int next;","static int next, burst;")
    edit(g,"int i = (next+j)%3;","""int i = burst>=2 ? (j==0 ? 0 : 1+(next+j-1)%2)
                             : (j==2 ? 0 : 1+(next+j)%2);""")
    edit(g,"next = (i+1)%3;","if (i) { next=i%2; if (burst<2) ++burst; } else burst=0;")


def prepare(root,n,folder):
    from research.experiments.article_wal_probe import Native,load_native
    root.mkdir()
    table = Native(root)
    table.exe = folder/root.name
    load_native(table,n)


def compile_arms(workers,folder,eager,variant):
    folder.mkdir(parents=True,exist_ok=True)
    def improved(root,edit):
        peers(root,edit)
        if variant:
            from research.cache.article_demand import demand,cluster_load,prefix
            demand(root,edit)
            if variant=="prefix":
                prefix(root,edit)
            if variant in ("packed","prefix"):
                cluster_load(root,edit)
        else:
            optimize(root,edit,workers,eager)
    def before(root,edit):
        peers(root,edit)
        if variant:
            optimize(root,edit)
    build_session(ROOT,folder/"before",before)
    build_session(ROOT,folder/"improved",improved)


def prime(clients,n,epoch):
    expected = None
    for name,c in clients.items():
        elapsed,data = c.query(1,MAX)
        if expected is None:
            expected = data
        require(data==expected,"public warmup mismatch")
        yield dict(rows=n,epoch=epoch+1,arm=name,ns=elapsed,bytes=len(data))


def main():
    p = argparse.ArgumentParser()
    sizes = [100000,1000000,10000000]
    p.add_argument("--sizes",type=int,nargs="+",choices=sizes,default=sizes)
    p.add_argument("--rounds",type=int,default=159)
    p.add_argument("--report-only",action="store_true")
    p.add_argument("--require-pg",action="store_true")
    p.add_argument("--workers",action="store_true")
    p.add_argument("--eager",action="store_true",help="start workers even before cache fill")
    p.add_argument("--unprimed",action="store_true",help="skip the initial full-domain query")
    p.add_argument("--demand",choices=["ranges","packed","prefix"])
    a = p.parse_args()
    if a.demand:
        if a.eager:
            p.error("demand has no eager mode")
        a.workers = a.unprimed = True
    folder = ROOT/"out/article-read-workers" if a.workers else OUT
    if a.eager and not a.workers:
        p.error("--eager requires --workers")
    if a.workers and not a.eager:
        folder = ROOT/"out/article-read-lazy"
    if a.unprimed:
        folder = folder.with_name(folder.name+"-unprimed")
    if a.demand:
        folder = ROOT/("out/article-demand-"+a.demand)
    require(a.rounds>0,"rounds")
    require(not any(k.startswith(("NX_WAL_","NX_INDEX_","NX_BULK_")) for k in os.environ),"tuning")
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    if not a.report_only:
        compile_arms(a.workers,folder,a.eager,a.demand)
    metrics,warm = [],[]
    for n in a.sizes:
        path = folder/f"{n}-{a.rounds}.json"
        if a.report_only:
            data,flush = json.loads(path.read_text())
        else:
            data,flush = run(n,a.rounds,arms=ARMS,folder=folder,session=Shared,pg=SeparatePg,
                             prime=None if a.unprimed else prime,prepare=prepare if a.demand else None)
            path.write_text(json.dumps([data,flush]))
        require(len(data)==24 and all(len(r[k])==a.rounds for r in data for k in ARMS),"counts")
        metrics.extend(metrics_for(n,data,ARMS))
        initial = [r for r in flush if "ns" in r]
        require(len(initial)==(0 if a.unprimed else 2*len(ARMS)),"warmup count")
        warm.extend(initial)
        write(folder/f"operations-{a.rounds}.csv",metrics)
        if not a.unprimed:
            write(folder/f"warm-{a.rounds}.csv",warm)
    ref = {(r["rows"],r["op"]):r for r in metrics if r["arm"]=="pg"}
    slow = [(r["rows"],r["op"],k) for r in metrics if r["arm"]=="improved"
            for k in ("median_us","p95_us","p99_us") if r[k]>ref[r["rows"],r["op"]][k]]
    print(len(slow),"/",3*len(ref),slow)
    if a.require_pg and slow:
        raise SystemExit(1)


if __name__=="__main__":
    main()
