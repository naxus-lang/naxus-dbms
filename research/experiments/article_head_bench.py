"""Compare NXA publication protocols with the same inputs, storage rotation and PG."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import struct
from tempfile import TemporaryDirectory

from research.experiments.article_commit_probe import (ROOT, STATEMENTS, Native, Pg, Session, block, build_session,
                                  clone_table, cluster, load_native, load_pg, metrics_for,
                                  operation, require, row, variant, write)
from research.experiments.article_sync_probe import trace
from tests.integration.check_articles import pack, pg_copy, sql_query
from tests.concurrency.check_transactions import block as frame

OUT = ROOT/"out/article-head"
ARMS = ("base","inline","previous","paired","pg")
MASK = {"base":0,"inline":2,"previous":7,"paired":0}
# Release and separate phase tracing each visit all four placements.
TRACE = (False,True, True,False, False,True, True,False)
FRAME = struct.Struct("=44Q")
PHASES = ("read","wal_write","wal_sync","data_write","data_sync","create","head_write_close",
          "head_sync","rename","dir_sync","reset_other","reset_sync","cut_edges","other")


def instrument(root,edit,mask):
    trace(root,edit)
    edit("src/engine/transaction/sync-order.h","sync_count, diag[32]","sync_count, diag[44]")
    # Compare concatenated WAL bytes even with a combined append.
    edit("src/engine/wal/tree-wal.h","slot[5]=crc32(crc32(slot[5],",
         "slot[5]=!sync_count ? crc32(slot[5],p,(uInt)k) : crc32(crc32(slot[5],")
    group = "src/engine/transaction/group.h"
    edit(group,"log_edit(group_crc);","log_edit(group_crc); diag[32]=sync_clock();")
    end = "run_checkpoint(1);" if mask&2 else "join_cut();"
    edit(group,end,end+" diag[33]=sync_clock(); diag[34]=times.append;")
    edit("src/engine/wal/tree-wal.h","    atomic_store(&worker_done,1);","""    if (trace_on) {
        diag[35]=written-t;
        diag[36]=published-synced;
        diag[37]=end-published;
        diag[38]=end-t;
        diag[43]=g->manifest_bytes;
    }
    atomic_store(&worker_done,1);""")
    marker = "    int h = -1;" if mask&4 else '    memcpy(temp, ".bulk.XXXXXX", sizeof temp);'
    edit("src/platform/common/io.c",marker,"    if (trace_on) diag[39]=sync_clock();\n"+marker)
    for index,marker in enumerate(("pending = 1;",'boundary("ready");',"new_nodes = pending = 0;"),40):
        edit("src/platform/common/io.c",marker,marker+f" if (trace_on) diag[{index}]=sync_clock();")


class Profile(Session):
    def apply(self,*ops):
        ns = super().apply(*ops)
        t = FRAME.unpack(self.read(FRAME.size))
        require(not t[30] and sum(t[:30:6])<=ns,"sync overlap")
        self.signatures.append((t[3],t[5],*t[9:12],t[43]))
        if len(ops)==1 and ops[0][0]==7:
            create,rename = t[40]-t[39],t[42]-t[41]
            parts = [t[31],t[34],t[0],t[35],t[6],create,t[36]-create-rename-t[12]-t[18],
                     t[12],rename,t[18],t[37]-t[24],t[24],t[33]-t[32]-t[38]]
            parts.append(ns-sum(parts))
            require(min(parts)>=0 and len(parts)==len(PHASES),parts)
            self.updates.append((ns,parts,list(t[1:30:6]),t[9],t[43]))
        return ns


def compile_arms():
    OUT.mkdir(parents=True,exist_ok=True)
    for traced in (False,True):
        for name,mask in MASK.items():
            if name=="paired":  # identical executable, format selected at creation
                continue
            def change(root,edit):
                variant(edit,mask)
                if traced:
                    instrument(root,edit,mask)
            build_session(ROOT,OUT/(("profile-" if traced else "")+name),change)


def canonical(data):
    if data[:4]!=b"NXD1":
        require(data[:4] in (b"NXA2",b"NXA3"),"unexpected head")
        return data
    stride = int.from_bytes(data[12:20],"big")
    slots = []
    for pos in (16384,16384+stride):
        length,inv = struct.unpack_from(">QQ",data,pos)
        require(length+inv==2**64-1 and length<=stride-16,"slot length")
        slots.append(data[pos+16:pos+16+length])
    return max(slots,key=lambda x: int.from_bytes(x[84:92],"big") if x[:4]==b"NXA3" else 0)


def fixture(path, data):
    # Only the test's private, closed clones. Never switch a live data set.
    with path.open("wb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())


def verify_heads(roots):
    images = []
    for root in roots:
        require(all((root/"wal.d"/name).stat().st_size==0 for name in ("a","b")),"WAL not reset")
        images.append(canonical((root/"tree.nxb").read_bytes()))
    require(len(set(images))==1,"different committed manifests")


def verify_restart(db,roots,n,end):
    model = {}
    for j in range(end):
        (a,u,d),_ = operation(j,n)
        model[a[0]],model[u[0]],model[d] = row(*a),row(*u),None
    keys = sorted(model)
    want = pack(model[k] for k in keys if model[k])
    req = pack((struct.pack(">I",k),)*2 for k in keys)
    for root in roots:
        v,out,_ = Native(root).view(b"\x04"+frame(req))
        require(v[1]==2*end and out==want,"restart mismatch")
    sql = sql_query(1,n+n//1000,2).split(" ORDER BY")[0]
    for i in range(0,len(keys),5000):
        group = keys[i:i+5000]
        actual = pg_copy(db,sql+" AND id IN ("+",".join(map(str,group))+") ORDER BY id")
        require(actual==pack(model[k] for k in group if model[k]),"PG values")
    require(int(db.sql("SELECT count(*) FROM articles"))==n,"PG size")


def epoch(db,roots,n,index,start,rounds,traced):
    saved = []
    with ExitStack() as stack:
        c = {}
        for name,root in zip(ARMS[:-1],roots,strict=True):
            exe = "base" if name=="paired" else name
            cls = Profile if traced else Session
            c[name] = cls(root,OUT/(("profile-" if traced else "")+exe))
            stack.callback(c[name].kill)
        require(len({x.version for x in c.values()})==1 and c["base"].version[1]==2*start,"version")
        c["pg"] = Pg(db,STATEMENTS)
        stack.callback(c["pg"].close)
        if not start:
            db.sql("CHECKPOINT")
        print(n,index,"profile" if traced else "release",start,flush=True)
        for b in range(-1,2*len(ARMS)):
            size = 50 if b<0 else rounds
            order = ARMS if b<len(ARMS) else ARMS[::-1]
            k = b%len(ARMS)
            answers = expected = None
            times,updates = {},{}
            for name in order[k:]+order[:k]:
                conn = c[name]
                conn.updates,conn.signatures = [],[]
                times[name],result = block(conn,n,start,size)
                if answers is None:
                    answers = result
                require(result==answers,(name,"query",b))
                if traced and name!="pg":
                    if expected is None:
                        expected = conn.signatures
                    require(conn.signatures==expected and len(expected)==4*size,"WAL or data mismatch")
                    require(len(conn.updates)==size,"updates")
                    updates[name] = conn.updates
            if b>=0:
                saved.append(dict(epoch=index,block=b,start=start,times=times,updates=updates))
            start += 2*size
    verify_heads(roots)
    return start,saved


def trial(n,rounds):
    with cluster.cluster() as db, TemporaryDirectory() as tmp:
        require(db.sql("SELECT current_setting('fsync'),current_setting('synchronous_commit'),"
                       "current_setting('full_page_writes'),current_setting('wal_sync_method'),"
                       "current_setting('shared_buffers')")=="on|on|on|fsync|64MB","PG settings")
        print(n,db.sql("SHOW server_version"),"loading",flush=True)
        seed = Path(tmp)/"seed"
        seed.mkdir()
        load_native(Native(seed),n,paired=True)
        load_pg(db,n,True)
        roots = [Path(tmp)/str(i) for i in range(4)]
        for i,root in enumerate(roots):
            clone_table(seed,root)
            if i!=3:
                path = root/"tree.nxb"
                fixture(path,canonical(path.read_bytes()))
        start,results = 0,[]
        for index,traced in enumerate(TRACE):
            shift = index//2
            if shift and index%2==0:
                # Rotate formats across physical copies only after exact head
                # comparison and empty WAL checks at the previous shutdown.
                a,b = roots[(shift+2)%4]/"tree.nxb",roots[(shift+3)%4]/"tree.nxb"
                require(a.read_bytes()[:4]==b"NXD1" and b.read_bytes()[:3]==b"NXA","placement")
                x,y = a.read_bytes(),b.read_bytes()
                fixture(a,y)
                fixture(b,x)
            start,records = epoch(db,roots[shift:]+roots[:shift],n,index,start,rounds,traced)
            results.extend(records)
        verify_restart(db,roots,n,start)
        print(n,"restart audit OK",2*start,flush=True)
        return results


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sizes",nargs="+",type=int,default=[100000,1000000,10000000],
                   choices=[100000,1000000,10000000])
    p.add_argument("--rounds",type=int,default=100)
    p.add_argument("--report-only",action="store_true")
    p.add_argument("--require-pg",action="store_true")
    args = p.parse_args()
    require(args.rounds>0,"empty trial")
    if not args.report_only:
        compile_arms()
    cluster.CONFIG += "\nshared_buffers='64MB'\nlog_min_duration_statement=-1\n"
    metrics = []
    for n in args.sizes:
        path = OUT/f"{n}-{args.rounds}.json"
        if args.report_only:
            records = json.loads(path.read_text())
        else:
            records = trial(n,args.rounds)
            path.write_text(json.dumps(records)+"\n")
        for traced in (False,True):
            data = [r["times"] for r in records if TRACE[r["epoch"]]==traced]
            require(len(data)==40 and all(len(r[name])==args.rounds for r in data for name in ARMS),"samples")
            metrics.extend(dict(build="profile" if traced else "release",**m)
                           for m in metrics_for(n,data,ARMS))
        write(OUT/f"operations-{args.rounds}.csv",metrics)
    ref = {(m["rows"],m["op"]):m for m in metrics if m["arm"]=="pg" and m["build"]=="release"}
    failed = [(m["rows"],m["op"],k) for m in metrics if m["arm"]=="paired" and m["build"]=="release"
              for k in ("median_us","p95_us","p99_us") if m[k]>ref[m["rows"],m["op"]][k]]
    print(len(failed),"/",3*len(ref),"slower than PostgreSQL",flush=True)
    if args.require_pg and failed:
        raise SystemExit(str(failed))


if __name__=="__main__":
    main()
