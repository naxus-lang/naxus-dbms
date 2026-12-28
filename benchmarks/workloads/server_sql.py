"""Sequential comparison of the v5/v6 server with the public embedded SQL API."""
import argparse
from datetime import datetime
import gc
import json
import os
from pathlib import Path
import platform
import struct
import sys
from tempfile import TemporaryDirectory
from time import clock_gettime_ns, CLOCK_MONOTONIC_RAW, monotonic

from benchmarks.workloads.embedded import digest, output
from benchmarks.workloads.embedded_sql import audit, binaries, measure, order, postgres_client, sources, write
from benchmarks.workloads.embedded_sql_model import OPS, ROUNDS, SAMPLES, SIZES, SQL, WARM, server_operations, setup, verify
from tests.server.sql_fixture import ADMIN, Database, request
from tools.build.embedded import ROOT


def literal(index, key, upper=0):
    # v5 only accepts SQL text. Both substitutions are generated integers.
    assert type(key) is type(upper) is int and min(key,upper)>=0
    return SQL[index].replace("$1",str(key)).replace("$2",str(upper))


def frame(obj):
    body=json.dumps(obj,separators=(",",":")).encode()
    return struct.pack("!I",len(body))+body


def encode(sql):
    return frame(request(sql,5))


def exchange(f,packet):
    f.write(packet)
    f.flush()
    header=f.read(4)
    if len(header)!=4:
        raise ConnectionError("incomplete SQL reply header")
    size,=struct.unpack("!I",header)
    assert 0<size<=65536
    data=f.read(size)
    if len(data)!=size:
        raise ConnectionError("incomplete SQL reply body")
    return data


def checked(data,version=5):
    r=json.loads(data)
    assert r["ok"] and r["id"]=="1" and r["v"]==version, str(r)[:500]
    return r


def single(f,packet,times):
    start=clock_gettime_ns(CLOCK_MONOTONIC_RAW)
    data=exchange(f,packet)
    times.append(clock_gettime_ns(CLOCK_MONOTONIC_RAW)-start)
    return checked(data)


def group(f,packets,times):
    start=clock_gettime_ns(CLOCK_MONOTONIC_RAW)
    # Check every intermediate reply before sending any further command.
    begin=checked(exchange(f,packets[0]))
    assert begin["tx"]=="active"
    # Keep the full wire replies for the independent oracle. Keeping all
    # decoded dicts/lists alive across transactions causes the client GC
    # to scan earlier replies during subsequent timed COMMITs.
    bodies=[]
    for packet in packets[1:-1]:
        body=exchange(f,packet)
        checked(body)
        bodies.append(body)
    try:
        data=exchange(f,packets[-1])
    except OSError as exc:
        # Preserve which final response was lost without logging SQL or retrying.
        operation="commit4" if packets[-1]==encode("commit") else "rollback4" if packets[-1]==encode("rollback") else "transaction"
        exc.add_note(f"final response {operation}, completed={len(times)}, iteration={len(times)+1} including warmup")
        raise
    times.append(clock_gettime_ns(CLOCK_MONOTONIC_RAW)-start)
    checked(data)
    bodies.append(data)
    return bodies


def decoded(replies):
    # Re-decode one complete group response at a time for the normal
    # row/transaction oracle. Other operations still use checked objects.
    for reply in replies:
        yield checked(reply) if isinstance(reply,bytes) else reply


class PreviewError(Exception):
    pass


def trial(db,packet,times,source):
    # A preview consumes one authenticated v6 session. Exclude the handshake
    # just as for ordinary SQL, but include the server's branch and diff.
    with db.api(ADMIN) as f:
        start=clock_gettime_ns(CLOCK_MONOTONIC_RAW)
        data=exchange(f,packet)
        times.append(clock_gettime_ns(CLOCK_MONOTONIC_RAW)-start)
        r=json.loads(data)
        assert r["id"]=="1" and r["v"]==6
        if not r["ok"]:
            assert not r["error"]["retryable"]
            raise PreviewError(r["error"]["code"])

        assert f.read(1)==b""
    assert r["sourceGeneration"]==source and r["sandbox"]
    assert r["sandboxGeneration"]["token"]!=source["token"] and r["sandboxGeneration"]["seq"]=="1"
    assert r["confirmedCommits"]==1 and r["completedStatements"]==2
    begin,edit,read,end=r["results"]
    assert all(x["ok"] for x in r["results"]) and begin["implicit"] and end["implicit"]
    assert end["outcome"]=="committed"
    # Adapt the two explicit statements for the shared oracle. The server
    # commits on a disposable branch, the source must stay byte-identical.
    return dict(ok=True,outcome="discarded",results=[edit,read],details=r["details"])


def fingerprint(path):
    return {p.relative_to(path):digest(p) for p in path.rglob("*") if p.is_file()}


def client_collections():
    return [level["collections"] for level in gc.get_stats()]


def workload(db,f,n,count,ns,issues,gc_counts=None):
    replies=[]
    for sql in setup(n):
        checked(exchange(f,encode(sql)))
    for index,op in enumerate(OPS[:12]):
        if op not in ns:
            continue
        block=ns[op]
        grouped=op in ("commit4","rollback4")
        if grouped:
            previous=client_collections()
        if op=="preview":
            before=fingerprint(db.path)
            source=checked(exchange(f,frame(dict(v=5,id="1",op="inspect"))))["generation"]
        for i in range(count):
            k=i*73%n
            if op in ("absent","insert","delete"):
                k=n+i
            elif op=="range16":
                k=i*73%(n-15)
            if grouped:
                statements=["begin",*(literal(index,(k+j)%n) for j in range(4)),op[:-1]]
                replies.extend(group(f,list(map(encode,statements)),block))
            elif op=="preview":
                packet=frame(dict(v=6,id="1",op="preview",singleTransaction=True,diff=True,
                                  details=True,timeoutMs=5000,sql=literal(index,k)+";"+literal(0,k)))
                start=monotonic()
                try:
                    replies.append(trial(db,packet,block,source))
                except (OSError,PreviewError) as e:
                    # Never reissue a request. Preserve the partial run, verify
                    # the original and continue only independent ordinary SQL.
                    issues.append(dict(index=i,elapsed=monotonic()-start,error=str(e),
                                       attempted_ns=block[i:]))
                    del block[i:]
                    print("incomplete preview",n,issues[-1],flush=True)
                    break
            else:
                replies.append(single(f,encode(literal(index,k,k+15)),block))
        if grouped and gc_counts is not None:
            # Whole block, including warmup and packet preparation. No
            # pause or sample is subtracted from the measured durations.
            gc_counts[op]=[b-a for a,b in zip(previous,client_collections(),strict=True)]
        if op=="preview":
            assert before==fingerprint(db.path)
    for iteration in range(count if "create_table" in ns else 0):
        for index,op in enumerate(OPS[12:],12):
            try:
                single(f,encode(SQL[index]),ns[op])
                if op=="create_table":
                    checked(exchange(f,encode(SQL[17])))
            except Exception as exc:
                exc.add_note(f"DDL {op}, completed={len(ns[op])}, iteration={iteration+1} including warmup")
                raise
    for k in range(0,n+count,512):
        replies.append(checked(exchange(f,encode(literal(18,k,k+512)))))
    replies.append(checked(exchange(f,frame(dict(v=5,id="1",op="inspect")))))
    return verify(decoded(replies),"server",n,count,True,preview_count=len(ns.get("preview",())),operations=tuple(ns))


def prepare_pair(work,versions):
    # Run both executables before the first pair. The first launch of a new
    # binary otherwise always falls in the same 256-row block. No SQL is
    # executed here and no store is shared with the measured runs.
    for mode in ("server","before"):
        with TemporaryDirectory(dir=work) as folder:
            db=Database(versions[mode],Path(os.path.relpath(folder))/"prepare")
            start=monotonic()
            db.init()
            print("prepare",mode,monotonic()-start,flush=True)


def server(exe,root,mode,n,count,operations=OPS):
    db=Database(exe,Path(os.path.relpath(root))/"store")
    ns={op:[] for op in operations}
    run=dict(mode=mode,rows=n,time=datetime.now().astimezone().isoformat(),load=os.getloadavg())
    issues=[]
    start=monotonic()
    db.init()
    if operations!=OPS:
        run["init_seconds"]=monotonic()-start
    with db.serve(),db.api(ADMIN) as f:
        counts={}
        expected=workload(db,f,n,count,ns,issues,counts)
        if counts:
            run["client_collections"]=counts
    audit(root,"persistent",None,expected,count,operations=operations)
    for name,row in ns.items():
        expected_count=issues[0]["index"] if name=="preview" and issues else count
        assert len(row)==expected_count and all(x>0 for x in row)
    run.update(ns=ns,checked=True,failures=len(issues),preview_errors=issues,retries=0,timed=True)
    return run


def suite(index):
    # Alternate each adjacent old/new pair. Rotate the pair as one block.
    blocks=(("published","server"),("persistent",),("postgres",),("memory","temporary"))
    return [m for group in order(blocks,index) for m in (group[::-1] if index%2 else group)]


def server_order(index,postgres=False,rounds=None):
    modes=("before","server","postgres") if postgres else ("before","server")
    if postgres and rounds==6:
        # Rotate each two-round pair, then reverse its second round.
        # Each mode occupies each position once in each size order.
        offset=index//2
        modes=modes[offset:]+modes[:offset]
    return modes[::-1] if index%2 else modes


def signature():
    files=sources()
    for file in ("benchmarks/workloads/server_sql.py","tests/server/sql_fixture.py",
                 "tests/server/check_sql.py","tools/build/sql.py"):
        files[file]=digest(ROOT/file)
    return files


def checkpoint(out,meta,resume):
    """Only reuse the verified prefix. Never reconnect to a failed store."""
    path=out/"environment.json"
    if not resume:
        write(path,meta)
        return {}
    if (out/"complete.json").exists():
        raise ValueError("already complete")
    original=json.loads(path.read_text())
    # SIZES, OPS and SQL are tuples in memory but arrays on disk.
    # Compare the same representation without dropping order or any fields.
    meta=json.loads(json.dumps(meta))
    for k in set(original)|set(meta):
        if k not in ("time","build_seconds") and (k not in original or k not in meta or original[k]!=meta[k]):
            raise ValueError(f"changed input: {k}")
    prefix={}
    with (out/"blocks.jsonl").open() as stream:
        for line in stream:
            entry=json.loads(line)
            name=entry["name"]
            if name in prefix or Path(name).name!=name or digest(out/name)!=entry["sha256"]:
                raise ValueError("invalid completed block")
            prefix[name]=entry["sha256"]
    return prefix


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("server",type=Path)
    parser.add_argument("baseline",type=Path)
    parser.add_argument("--server-only",action="store_true",help="pair with the previous server only")
    parser.add_argument("--quick",choices=OPS)
    parser.add_argument("--quick-postgres",action="store_true")
    parser.add_argument("--rounds",type=int,default=ROUNDS)
    parser.add_argument("--samples",type=int,default=SAMPLES)
    parser.add_argument("--resume",action="store_true",help="continue with a fresh DB after an interruption")
    args=parser.parse_args()
    if not __debug__ or args.rounds<1 or not 1<=args.samples<=4096-WARM:
        parser.error("enable assertions and use positive counts up to 4080 samples")
    if args.quick and not args.server_only:
        parser.error("--quick requires --server-only")
    if args.quick_postgres and not args.quick:
        parser.error("--quick-postgres requires --quick")
    operations=server_operations(args.quick)
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=args.resume)
    ref="before" if args.server_only else "published"
    versions={"server":args.server.resolve(strict=True),ref:args.baseline.resolve(strict=True)}
    code=signature()
    with TemporaryDirectory(dir=out) as tmp:
        work=Path(tmp)
        start=monotonic()
        extra={}
        if not args.server_only or args.quick_postgres:
            bindir=Path(output("pg_config","--bindir"))
            if args.quick_postgres:
                postgres_client(work,quick=True)
                extra.update(quick_postgres=True)
                if args.rounds==6:
                    extra.update(quick_permutations=True)
            else:
                binaries(work,args.sdk,True)
                extra.update(app=digest(work/"app"))
            extra.update(client=digest(work/"pg"),postgres=output(bindir/"postgres","--version"))
        meta=dict(time=datetime.now().astimezone().isoformat(),python=sys.version,os=platform.platform(),
                  build_seconds=monotonic()-start,cpu=output("sysctl","-n","machdep.cpu.brand_string"),
                  head=output("git","rev-parse","HEAD",cwd=ROOT),source_sha256=code,
                  sdk=digest(args.sdk/"bin/naxus-compiler"),cc=output("cc","--version").splitlines()[0],
                  versions={k:digest(v) for k,v in versions.items()},sizes=SIZES,warmup=WARM,
                  rounds=args.rounds,measured=args.samples,operations=OPS,sql=SQL,**extra)
        if any(op in operations for op in ("commit4","rollback4")):
            meta.update(group_replies="checked-wire-v1",gc_enabled=gc.isenabled(),gc_threshold=gc.get_threshold())
        if args.quick:
            meta.update(quick=args.quick,operations=operations,prepare_pair=True)
        prefix=checkpoint(out,meta,args.resume)
        if args.quick:
            prepare_pair(work,versions)
        with (out/"blocks.jsonl").open("a" if args.resume else "x"):
            pass
        completed=iter(prefix)
        resumed=len(prefix)
        started=monotonic()
        count=WARM+args.samples
        for i in range(args.rounds):
            modes=server_order(i,args.quick_postgres,args.rounds) if args.server_only else suite(i)
            for n in (SIZES if i%2==0 else SIZES[::-1]):
                for pos,mode in enumerate(modes,1):
                    path=out/f"{i+1:02}-{n}-{mode}.json"
                    if (name:=next(completed,None)) is not None:
                        if name!=path.name:
                            raise ValueError("non-contiguous checkpoint")
                        continue
                    if path.exists():
                        raise ValueError(f"unverified block: {path}")
                    start=monotonic()
                    print("start",i+1,n,mode,flush=True)
                    with TemporaryDirectory(dir=work) as directory:
                        root=Path(directory)
                        if mode in versions:
                            r=server(versions[mode],root,mode,n,count,operations)
                        else:
                            assert not args.server_only or (args.quick_postgres and mode=="postgres")
                            exe=work/("pg" if mode=="postgres" else "app")
                            r=measure(exe,root,mode,bindir,n,count,True,operations=operations)
                    r.update(round=i+1,order=pos)
                    write(path,r)
                    with (out/"blocks.jsonl").open("a") as stream:
                        print(json.dumps(dict(name=path.name,sha256=digest(path))),file=stream)
                    print(i+1,n,mode,"OK",round(monotonic()-start,2),flush=True)
        assert signature()==code and all(digest(v)==meta["versions"][k] for k,v in versions.items())
        assert next(completed,None) is None
        write(out/"complete.json",dict(seconds=monotonic()-started,resumed_blocks=resumed,
                                      finished=datetime.now().astimezone().isoformat()))


if __name__=="__main__":
    main()
