"""Run fresh previous/current pairs, writeback controls or point tests."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmarks.workloads.compare_edits import ROOT, SIZES
from research.storage.compact_tree import repack
from tools.profiling.io_watch import Watch
from benchmarks.workloads.managed_native import baseline, native_trial
from benchmarks.workloads.managed_probe import workload
from benchmarks.workloads.managed_reads import trials

REV = "e84ecb45a1a3c0c292692717b637928495fc87df"
OLD = ROOT/"out/e84ecb4-kv-bulk"


def trial(n,run,engine):
    old = engine in ("previous","baseline-burst")
    watch = Watch() if engine in ("burst","serial","baseline-burst") else None
    vacuum = repack if engine=="compact" and run==1 else None
    row = native_trial(n,run,engine,workload,service="wal-reuse" if old else "wal-compact",
                       binary=OLD if old else None,repack=vacuum,observe=watch)
    row.update(engine=engine,rows=n,run=run,previous=REV if old else None)
    if watch:
        row["watch"] = watch.trace
    return row


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode",choices=["build","compare","control","points"])
    p.add_argument("--sdk",type=Path,default=ROOT/".work/sdk")
    p.add_argument("--root",type=Path,default=ROOT/"out/compact")
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--runs",type=int,nargs="+",choices=(1,2),default=(1,2))
    args = p.parse_args()
    args.root.mkdir(parents=True,exist_ok=True)
    if args.mode=="build":
        baseline(args.sdk.resolve(),REV,OLD)
    elif args.mode=="points":
        for n in args.sizes:
            with TemporaryDirectory() as tmp:
                data = trials(Path(tmp),n,previous=OLD)
            (args.root/f"reads-nx-{n}.json").write_text(json.dumps(data)+"\n")
    else:
        controls = args.mode=="control"
        engines = ["baseline-burst","burst","serial"] if controls else ["previous","compact"]
        for run in args.runs:
            for n in ([max(SIZES)] if controls else args.sizes):
                for engine in engines[::1 if run==1 else -1]:
                    print("start",engine,n,run,flush=True)
                    data = trial(n,run,engine)
                    (args.root/f"{engine}-{n}-{run}.json").write_text(json.dumps(data)+"\n")
                    print("verified",engine,n,run,flush=True)
