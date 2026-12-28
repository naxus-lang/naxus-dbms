"""Release embedded SQL benchmark. Only fresh, private stores are used."""
import argparse
from contextlib import contextmanager, nullcontext
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import select
import subprocess as sp
from time import monotonic
import sys
from tempfile import TemporaryDirectory

from benchmarks.workloads.embedded import digest, output
from benchmarks.workloads.embedded_sql_model import (
    MODES, OPS, POINTS, ROUNDS, SAMPLES, SIZES, SQL, WARM, server_operations, setup, summarize, verify, writes_per_cycle)
from tests.concurrency.check_sql_branch import image
from tests.recovery.sql_schema import secondary
from tools.build.embedded import ROOT, build


def write(path, record):
    with path.open("x") as f:
        json.dump(record,f,indent=2)
        f.write("\n")


def files(path):
    stats=[p.stat() for p in path.rglob("*") if p.is_file()]
    return dict(bytes=sum(st.st_size for st in stats),allocated=sum(st.st_blocks*512 for st in stats))


class Control:
    def __init__(self, root, bindir, env):
        self.home=root/"cluster"
        self.log=root/"server.log"
        self.env=env
        self.bin=bindir
        self.ctl=[bindir/"pg_ctl","-D",self.home,"-w","-l",self.log]

    def sql(self, text):
        return output(self.bin/"psql","-XAt","-v","ON_ERROR_STOP=1","-h",self.sock,"-p","55439",
                      "-U","nxbench","-d","postgres","-c",text,env=self.env,timeout=30)

    @contextmanager
    def running(self):
        with TemporaryDirectory(prefix="nx-sql-",dir="/private/tmp") as sock:
            self.sock=sock
            sp.run([self.bin/"initdb","-D",self.home,"--no-locale","-E","UTF8","-A","trust",
                    "-U","nxbench"],stdout=sp.DEVNULL,env=self.env,check=True,timeout=60)
            with (self.home/"postgresql.conf").open("a") as f:
                f.write(f"""
listen_addresses = ''
unix_socket_directories = '{sock}'
unix_socket_permissions = 0700
port = 55439
fsync = on
wal_sync_method = fsync
synchronous_commit = on
full_page_writes = on
autovacuum = on
max_parallel_workers_per_gather = 0
""")
            try:
                sp.run(self.ctl+["start"],stdout=sp.DEVNULL,env=self.env,check=True,timeout=60)
                names=("server_version","fsync","wal_sync_method","synchronous_commit","full_page_writes",
                       "autovacuum","synchronous_standby_names","shared_buffers","work_mem",
                       "max_parallel_workers_per_gather","default_transaction_isolation","listen_addresses")
                self.settings=json.loads(self.sql("SELECT json_object_agg(name, setting) FROM pg_settings "
                                                  f"WHERE name IN {names}"))
                assert set(names)==set(self.settings)
                for key in ("fsync","synchronous_commit","full_page_writes","autovacuum"):
                    assert self.settings[key]=="on"
                assert self.settings["wal_sync_method"]=="fsync"
                assert not self.settings["synchronous_standby_names"] and not self.settings["listen_addresses"]
                assert self.settings["max_parallel_workers_per_gather"]=="0"
                self.baseline=files(self.home)
                yield [sock]
            finally:
                if (self.home/"postmaster.pid").exists():
                    sp.run(self.ctl+["-m","fast","stop"],env=self.env,check=True,
                           stdout=sp.DEVNULL,timeout=60)


def snapshot(child, root, mode, pos):
    assert select.select([child.stdout],[],[],120)[0],(mode,pos)
    info={}
    if mode=="postgres":
        label,relation,lsn=child.stdout.readline().split()
        assert label==b"%"
        info.update(relation=int(relation),lsn=int(lsn))
    raw=child.stdout.readline().split()
    assert raw and raw[0]==b"@" and int(raw[1])==pos,(mode,pos,raw[:12])
    names=["peak_rss","heap","temporary","temp_allocated","rss","footprint","written"]
    if mode=="postgres":
        names.extend(("backend_rss","backend_footprint","backend_written"))
    info.update(zip(names,map(int,raw[2:]),strict=True))
    assert info["peak_rss"]>0 and info["rss"]>0
    if mode=="postgres":
        info.update(files(root/"cluster"))
        info["wal"]=files(root/"cluster/pg_wal")["bytes"]
    elif mode=="persistent":
        info.update(files(root/"store"))
        info["wal"]=files(root/"store/data/wal.d")["bytes"]
        assert not info["wal"]
    else:
        assert not list(root.iterdir()) and (info["temporary"]>0)==(mode=="temporary")
        info.update(bytes=info["temporary"],allocated=info["temp_allocated"],wal=0)
    child.stdin.write(b"K")
    return info


def audit(root, mode, server, expected, count, *, operations=OPS):
    if mode=="persistent":
        _,seq,_,items=image(root/"store/data")
        assert seq==len(list(setup(len(expected))))+writes_per_cycle(operations)*count
        rows={key:v for key,v in items.items() if key[0]==32}
        index={key:v for key,v in items.items() if key[0]==48}
        assert len(rows)==len(index)==len(expected)
        for k,tag,v in expected:
            key=b"\x20"+(1).to_bytes(4)+(k+2**31).to_bytes(4)
            assert rows[key]==b"\x01\x01\x00"+(tag+2**31).to_bytes(4)+(v+2**31).to_bytes(4)
            assert secondary(1,tag,k) in index
    elif mode=="postgres":
        data=server.sql("select k,tag,v from items order by k")
        assert [list(map(int,line.split("|"))) for line in data.splitlines()]==expected
        assert server.sql("select count(*) from pg_indexes where tablename='items'")== "2"
    else:
        assert not list(root.iterdir())


def selected_operations(operations):
    if not operations or server_operations(operations[0])!=operations:
        raise ValueError("invalid quick operation set")
    return "--operations="+"".join("1" if op in operations else "0" for op in OPS)


def measure(exe, root, mode, bindir, n, count, timed, *, operations=OPS):
    selected=[]
    if operations!=OPS:
        if mode!="postgres" or not timed:
            raise ValueError("only timed PostgreSQL controls can select operations")
        selected=[selected_operations(operations)]
    env={k:v for k,v in os.environ.items() if not k.startswith("PG")}
    env.update(SQL_MODE=str(MODES.index(mode)),SQL_ROWS=str(n),SQL_COUNT=str(count),
               SQL_TIMED=str(int(timed)),TMPDIR=str(root),LC_ALL="C")
    server=Control(root,bindir,env) if mode=="postgres" else None
    run=dict(mode=mode,rows=n,timed=timed,points={},ns={},
             time=datetime.now().astimezone().isoformat(),load=os.getloadavg())
    with server.running() if server else nullcontext([]) as args:
        with sp.Popen([exe,*args,*selected,*SQL,*setup(n)],env=env,cwd=root,stdin=sp.PIPE,
                      stdout=sp.PIPE,bufsize=0) as child:
            try:
                if not timed:
                    for i,point in enumerate(POINTS):
                        run["points"][point]=snapshot(child,root,mode,i)
                raw,_=child.communicate(timeout=180)
                assert child.returncode==0,(mode,n,child.returncode,raw[-350:])
            finally:
                if child.poll() is None:
                    child.kill()
        lines=raw.splitlines()
        if timed:
            for op,line in zip(operations,lines[-len(operations):],strict=True):
                mark,number,*data=line.split()
                assert mark==b"#" and int(number)==OPS.index(op) and len(data)==count
                run["ns"][op]=list(map(int,data))
                assert min(run["ns"][op])>0
            lines=lines[:-len(operations)]
        expected=verify((json.loads(line) for line in lines),mode,n,count,timed,operations=operations)
        audit(root,mode,server,expected,count,operations=operations)
        run.update(checked=True,failures=0,retries=0)
        if server:
            run.update(settings=server.settings,cluster_before=server.baseline)
    return run


def binaries(work,sdk,postgres):
    app=work/"app"
    build(sdk,ROOT/"benchmarks/embedded_sql",app,sql=True)
    if postgres:
        postgres_client(work)


def postgres_client(work, *, quick=False):
    flags=["-DNX_QUICK_POSTGRES"] if quick else []
    sp.run(["cc",*flags,"-O2","-Wall","-Wextra","-Werror","-I"+output("pg_config","--includedir"),
            ROOT/"benchmarks/drivers/embedded_sql_pg.c",ROOT/"benchmarks/embedded_sql/host.c",
            "-L"+output("pg_config","--libdir"),"-lpq","-o",work/"pg"],check=True)


def sources():
    paths=[ROOT/"benchmarks/drivers/embedded_sql_pg.c",ROOT/"tools/build/embedded.py",
           ROOT/"benchmarks/workloads/embedded.py",ROOT/"tests/concurrency/check_sql_branch.py",
           ROOT/"tests/recovery/sql_schema.py"]
    paths.extend((ROOT/"benchmarks/workloads").glob("embedded_sql*.py"))
    for parent in ("src","benchmarks/embedded_sql"):
        paths.extend(p for p in (ROOT/parent).rglob("*") if p.is_file())
    return {str(p.relative_to(ROOT)):digest(p) for p in sorted(paths)}


def order(modes,index):
    shift=(index//2)%len(modes)
    series=modes[shift:]+modes[:shift]
    return series[::-1] if index%2 else series


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--postgres",action="store_true")
    parser.add_argument("--rounds",type=int,default=ROUNDS)
    parser.add_argument("--samples",type=int,default=SAMPLES)
    args=parser.parse_args()
    if not __debug__ or args.rounds<1 or not 1<=args.samples<=4096-WARM:
        parser.error("enable assertions and use 1 or more rounds with 1..4080 samples")
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    bindir=Path(output("pg_config","--bindir")) if args.postgres else None
    modes=MODES if bindir else MODES[:-1]
    runs=[]
    with TemporaryDirectory(dir=out) as tmp:
        work=Path(tmp)
        start=monotonic()
        binaries(work,args.sdk,args.postgres)
        build_seconds=monotonic()-start
        meta=dict(time=datetime.now().astimezone().isoformat(),cpu=output("sysctl","-n","machdep.cpu.brand_string"),
                  platform=platform.platform(),python=sys.version,cc=output("cc","--version").splitlines()[0],
                  sdk=digest(args.sdk/"bin/naxus-compiler"),head=output("git","rev-parse","HEAD",cwd=ROOT),
                  build_seconds=build_seconds,app=digest(work/"app"),source_sha256=sources(),rounds=args.rounds,measured=args.samples,
                  warmup=WARM,sizes=SIZES,sql=SQL,operations=OPS,modes=modes)
        if bindir:
            meta.update(postgres=output(bindir/"postgres","--version"),client=digest(work/"pg"))
        write(out/"environment.json",meta)
        for i in range(args.rounds+1):
            timed=i<args.rounds
            label=f"{i+1:02}" if timed else "usage"
            for n in (SIZES if i%2==0 else SIZES[::-1]):
                for pos,mode in enumerate(order(modes,i),1):
                    exe=work/("pg" if mode=="postgres" else "app")
                    with TemporaryDirectory(dir=work) as root:
                        run=measure(exe,Path(root),mode,bindir,n,WARM+args.samples,timed)
                    run.update(round=i+1,order=pos)
                    write(out/f"{label}-{n}-{mode}.json",run)
                    runs.append(run)
                    print(label,n,mode,"OK",flush=True)
        assert sources()==meta["source_sha256"]
        write(out/"summary.json",summarize(runs,args.rounds,args.samples,modes))


if __name__=="__main__":
    main()
