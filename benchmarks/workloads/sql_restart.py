"""End-to-end restart after one acknowledged write. Use only private stores."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import select
import signal
import subprocess as sp
from tempfile import TemporaryDirectory
from time import monotonic, perf_counter_ns

from benchmarks.workloads.embedded_sql import Control, sources, write
from benchmarks.workloads.embedded_sql_model import OPS, ROUNDS, SIZES, SQL, setup
from benchmarks.workloads.embedded import digest, output
from tests.embedded_sql.storage_fixture import App
from tools.build.embedded import ROOT, build

EDIT = "update items set v=v+1 where k=0 returning k,v"
LOOK = "select k,v from items where k=0"
CHECK = "select k,tag,v from items"


def explain(n):
    # Separate, untimed literal examples. These do not assert that a cached
    # PostgreSQL prepared statement always chooses the same plan.
    return {key:sql.replace("$1",str(n if key=="absent" else n//2)).replace("$2",str(n//2+15))
            for key,sql in zip(OPS[:6],SQL[:6],strict=True)}


def until(stream, marker):
    data=b""
    end=monotonic()+30
    while marker not in data:
        if not select.select([stream],[],[],max(0,end-monotonic()))[0]:
            raise TimeoutError(marker,data[-250:])
        part=os.read(stream.fileno(),8192)
        if not part or len(data)>1_000_000:
            raise RuntimeError(marker,data[-250:])
        data+=part
    return data


def check(n,rows):
    assert sorted(rows)==[[k,n-1-k,k%97+int(k==0)] for k in range(n)]


def embedded(root,work,n):
    app=App(work/"seed",root)
    db=root/"store"
    probes=explain(n)
    commands=[*setup(n),*("explain "+sql for sql in probes.values()),EDIT,"@hold"]
    with sp.Popen(**app.command(db,commands),stdin=sp.PIPE) as child:
        try:
            lines=until(child.stdout,b"ready\n").splitlines()
            assert len(lines)==2*(len(commands)-1)+1 and all(x==b"0" for x in lines[:-1:2])
            plans=dict(zip(probes,(json.loads(row)["plan"] for row in lines[1:-3:2][-len(probes):]),strict=True))
            ack=json.loads(lines[-2])
            assert ack["outcome"]=="committed" and ack["rows"]==[[0,1]]
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
        assert child.returncode==-signal.SIGKILL
    assert all(not (db/"data/wal.d"/name).stat().st_size for name in ("a","b"))
    start=perf_counter_ns()
    reply=sp.run([work/"read",db,LOOK],cwd=root,capture_output=True,check=True,timeout=30)
    ns=perf_counter_ns()-start
    first=json.loads(reply.stdout)
    assert not reply.stderr and first["rows"]==[[0,1]] and first["generation"]==ack["generation"]
    # Bound each verification result independently of the table size.
    result=app.ok(db,[CHECK+f" where k>={i} and k<{i+512}" for i in range(0,n,512)])
    check(n,[row for reply in result for row in reply["rows"]])
    return dict(ns=ns,plans=plans,seq=ack["generation"]["seq"],wal_pending=False)


def postgres(root,bindir,n):
    env={k:v for k,v in os.environ.items() if not k.startswith("PG")}
    env.update(TMPDIR=str(root),LC_ALL="C")
    db=Control(root,bindir,env)
    with db.running():
        for sql in setup(n):
            db.sql(sql)
        db.sql("analyze items")
        plans={key:json.loads(db.sql("explain (format json) "+sql))[0]["Plan"]
               for key,sql in explain(n).items()}
        ack=db.sql(EDIT).splitlines()
        assert ack in (["0|1","UPDATE 1"],["0|1"]),ack
        sp.run(db.ctl+["-m","immediate","stop"],check=True,env=env,stdout=sp.DEVNULL,timeout=60)
        start=perf_counter_ns()
        with sp.Popen([bindir/"postgres","-D",db.home],env=env,stdout=sp.DEVNULL,stderr=sp.PIPE) as server:
            try:
                log=until(server.stderr,b"database system is ready to accept connections")
                ready=perf_counter_ns()-start
                first=db.sql(LOOK)
                ns=perf_counter_ns()-start
                assert first=="0|1" and b"automatic recovery in progress" in log,log[-1200:]
                check(n,[list(map(int,line.split("|"))) for line in db.sql(CHECK).splitlines()])
            finally:
                server.terminate()
                server.communicate(timeout=30)
        assert server.returncode==0
    return dict(ns=ns,plans=plans,ready_ns=ready,automatic_recovery=True,settings=db.settings)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--rounds",type=int,default=ROUNDS)
    args=parser.parse_args()
    if not __debug__ or args.rounds<1:
        parser.error("enable assertions and use positive rounds")
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    bindir=Path(output("pg_config","--bindir"))
    with TemporaryDirectory(dir=out) as tmp:
        work=Path(tmp)
        build(args.sdk,ROOT/"tests/embedded_sql",work/"seed",sql=True)
        build(args.sdk,ROOT/"examples/embedded-sql-store",work/"read",sql=True)
        # The server and psql have already started once during fixture
        # creation. Prime the newly linked reader on a disposable empty DB.
        start=perf_counter_ns()
        assert json.loads(output(work/"read",":memory:","select 1"))["rows"]==[[1]]
        prime_ns=perf_counter_ns()-start
        hashes=sources()
        write(out/"environment.json",dict(head=output("git","rev-parse","HEAD",cwd=ROOT),
              sdk=digest(args.sdk/"bin/naxus-compiler"),time=datetime.now().astimezone().isoformat(),
              reader=digest(work/"read"),prime_ns=prime_ns,seed=digest(work/"seed"),source=hashes,
              driver=digest(Path(__file__)),rounds=args.rounds))
        for i in range(args.rounds):
            for n in SIZES if i%2==0 else SIZES[::-1]:
                for pg in (i%2,1-i%2):
                    name="postgres" if pg else "persistent"
                    with TemporaryDirectory(dir=work) as d:
                        result=postgres(Path(d),bindir,n) if pg else embedded(Path(d),work,n)
                    result.update(round=i+1,mode=name,rows=n)
                    write(out/f"{i+1:02}-{n}-{name}.json",result)
                    print(i+1,n,name,result["ns"],flush=True)
        assert sources()==hashes


if __name__=="__main__":
    main()
