"""Run all native DBMS operation matrices serially in a private worktree subdirectory."""
import argparse
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys

from benchmarks.workloads.embedded import digest, output
from benchmarks.workloads.embedded_sql import write
from benchmarks.workloads.embedded_sql_model import OPS, SAMPLES, quick_counts
from tools.build.sql import ROOT

PUBLISHED="738c834b85a6a3018de2dc57d352c22e6dff7abc"
INPUTS=("src","tools","benchmarks","examples","tests","research/codec/check.py","naxus.toml")
PY=(sys.executable,"-B","-u")


def hashes(root,paths):
    return {str(f.relative_to(root)):digest(f) for item in paths
            for f in ([item] if item.is_file() else sorted(item.rglob("*")))
            if f.is_file() and "__pycache__" not in f.parts and ".naxus" not in f.parts
            and "out" not in f.relative_to(root).parts and f.name!=".DS_Store" and f.suffix!=".md"}


def snapshot(root,sdk,previous,resume,server_only=False,quick=None,quick_rounds=2,quick_postgres=False):
    tree=root/"current"
    files=hashes(ROOT,[ROOT/p for p in INPUTS])
    manifest=dict(files=files,driver=digest(Path(__file__)),sdk=digest(sdk/"SHA256SUMS"),
                  head=output("git","rev-parse","HEAD",cwd=ROOT),published=PUBLISHED,
                  previous=str(previous) if previous else None,python=sys.version,
                  pg=None if server_only and not quick_postgres else output("pg_config","--version"),cc=output("cc","--version"))
    if quick:
        manifest.update(quick=quick,quick_rounds=quick_rounds)
        if quick_postgres:
            manifest.update(quick_postgres=True)
    if server_only:
        before=products(previous,"build-sql")
        if before!=json.loads((previous/"build-sql.ok").read_text()):
            raise ValueError("previous server changed")
        manifest.update(before=before,published=None)
    if resume:
        if (root/"finished.json").exists() or json.loads((root/"inputs.json").read_text())!=manifest:
            raise ValueError("finished or changed inputs")
    else:
        root.mkdir(parents=True,exist_ok=False)
        for name in files:
            dest=tree/name
            dest.parent.mkdir(parents=True,exist_ok=True)
            shutil.copy2(ROOT/name,dest)
        if not server_only:
            old=root/"published"
            old.mkdir()
            archive=sp.check_output(["git","archive",PUBLISHED,"src","tools/build"],cwd=ROOT)
            sp.run(["tar","-xf","-","-C",old],input=archive,check=True)
        write(root/"inputs.json",manifest)
    assert hashes(tree,[tree/p for p in INPUTS])==files
    return tree


def commands(root,sdk,server_previous=None,quick=None,quick_rounds=2,quick_postgres=False):
    if quick_postgres and not (server_previous and quick):
        raise ValueError("--quick-postgres requires a quick pair")
    if quick and (type(quick_rounds) is not int or quick_rounds not in quick_counts(quick_postgres)):
        raise ValueError("quick comparisons require 2 or 4 rounds, or 6 with PostgreSQL")
    old=root/"published"
    current=root/"current"
    baseline=old/"out/release/naxus-dbms"
    server=current/"out/release/naxus-dbms"
    if server_previous:
        yield "build-sql",[*PY,"-m","tools.build.sql",sdk]
        short=["--quick",quick,"--rounds",str(quick_rounds),"--samples",str(SAMPLES)] if quick else []
        if quick_postgres:
            short.append("--quick-postgres")
        yield "measured",[*PY,"-m","benchmarks.workloads.server_sql",sdk,root/"measured",
                          server,server_previous/"current/out/release/naxus-dbms","--server-only",*short]
        return
    yield "published-kv",[*PY,old/"tools/build/embedded.py",sdk,"benchmarks/embedded",old/"kv"]
    yield "published-sql",[*PY,old/"tools/build/sql.py",sdk]
    yield "build-kv",[*PY,"-m","tools.build.build",sdk]
    yield "build-sql",[*PY,"-m","tools.build.sql",sdk]
    for name in ("kv1","kv2"):
        yield name,[*PY,"-m","benchmarks.workloads.embedded",sdk,root/name,
                    "--baseline",old/"kv","--rounds","8","--postgres"]
    yield "measured",[*PY,"-m","benchmarks.workloads.server_sql",sdk,root/"measured",
                      server,baseline,"--rounds","8","--samples","256"]
    yield "reads",[*PY,"-m","benchmarks.workloads.sql_snapshot",root/"measured",
                   root/"reads",server,baseline]
    yield "csv",[*PY,"-m","benchmarks.reports.server_sql",root/"measured",root/"csv",root/"kv1",root/"kv2"]
    yield "embedded",[*PY,"-m","benchmarks.workloads.embedded_sql",sdk,root/"embedded",
                      "--postgres","--rounds","8","--samples","256"]
    yield "restart",[*PY,"-m","benchmarks.workloads.sql_restart",sdk,root/"restart","--rounds","8"]
    yield "resources",[*PY,"-m","benchmarks.reports.embedded_sql",root/"embedded",
                       root/"resources","--restart",root/"restart"]


def products(root,name):
    paths={"published-kv":"published/kv","published-sql":"published/out/release/naxus-dbms",
           "build-kv":"current/out/release/kv-bulk","build-sql":"current/out/release/naxus-dbms"}
    path=root/paths.get(name,name)
    result={str(path.relative_to(root)):digest(path)} if path.is_file() else hashes(root,[path])
    if not result:
        raise ValueError(f"missing output for {name}")
    return result


def execute(root,sdk,previous,resume,server_only=False,quick=None,quick_rounds=2,quick_postgres=False):
    tree=snapshot(root,sdk,previous,resume,server_only,quick,quick_rounds,quick_postgres)
    stamp=datetime.now().strftime("%Y%m%dT%H%M%S%f")
    logs=root/"logs"/stamp
    logs.mkdir(parents=True)
    with (logs/"sdk.log").open("x") as f:
        sp.run(["shasum","-a","256","-c","SHA256SUMS"],cwd=sdk,stdout=f,check=True)
    for name,command in commands(root,sdk,previous if server_only else None,quick,quick_rounds,quick_postgres):
        seal=root/(name+".ok")
        if seal.exists():
            assert resume and json.loads(seal.read_text())==products(root,name)
            continue
        if resume and (root/name).exists():
            if name=="measured" and (root/name/"blocks.jsonl").is_file() and not (root/name/"complete.json").exists():
                command.append("--resume")
            else:
                (root/name).rename(logs/(name+"-incomplete"))
        print(datetime.now().isoformat(),name,flush=True)
        with (logs/(name+".log")).open("x") as log:
            proc=sp.run(command,cwd=tree,stdout=log,stderr=sp.STDOUT)
        if proc.returncode:
            write(logs/"failed.json",dict(stage=name,code=proc.returncode))
            raise SystemExit(f"{name} failed, see {log.name}")
        write(seal,products(root,name))
    snapshot(root,sdk,previous,True,server_only,quick,quick_rounds,quick_postgres)
    if server_only:
        from benchmarks.reports.server_pair import finish
        return finish(root,previous,quick=quick)
    from benchmarks.reports.milestone import finish
    return finish(root,previous)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out",type=Path,help="new directory below .work")
    parser.add_argument("--sdk",type=Path,default=ROOT/".work/sdk")
    parser.add_argument("--previous",type=Path)
    parser.add_argument("--server-only",action="store_true",help="pair two trusted local server builds")
    parser.add_argument("--quick",choices=OPS,help="alternating server pairs for one operation and its dependencies")
    parser.add_argument("--quick-postgres",action="store_true",help="include PostgreSQL in each quick server round")
    parser.add_argument("--quick-rounds",type=int,choices=quick_counts(True),help="rounds per size (default 2, 6 requires --quick-postgres)")
    parser.add_argument("--resume",action="store_true")
    args=parser.parse_args()
    root=args.out.resolve()
    previous=args.previous.resolve(strict=True) if args.previous else None
    if args.quick_postgres and not args.quick:
        parser.error("--quick-postgres requires --quick")
    if args.quick_rounds is not None and not args.quick:
        parser.error("--quick-rounds requires --quick")
    if args.quick_rounds is not None and args.quick_rounds not in quick_counts(args.quick_postgres):
        parser.error("6 rounds require --quick-postgres")
    if args.quick:
        args.server_only=True
    if args.server_only and previous is None:
        parser.error("--server-only and --quick require --previous")
    if not __debug__ or (ROOT/".work").resolve() not in root.parents:
        parser.error("enable assertions and use a private directory below .work")
    common=Path(output("git","rev-parse","--path-format=absolute","--git-common-dir",cwd=ROOT))
    fd=os.open(common,os.O_RDONLY|os.O_DIRECTORY)
    try:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return execute(root,args.sdk.resolve(strict=True),previous,args.resume,args.server_only,args.quick,args.quick_rounds or 2,args.quick_postgres)
    finally:
        os.close(fd)


if __name__=="__main__":
    sys.exit(main())
