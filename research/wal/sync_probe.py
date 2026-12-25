"""Measure fsync overlap, gate wait and completion on fresh paired datasets."""
import argparse
import json
import platform
import time

from benchmarks.workloads.platform_probe import ROOT, SIZES, audit, fingerprint, native_trial, pg_trial, workload, check

OUT = ROOT/"out/sync"
POLICY = {"base":0,"gate":1,"ordered":2,"groups":3,"paced":4}


def clock_offset():
    # macOS monotonic uptime excludes sleep but PostgreSQL statement
    # duration may include it. Discard interrupted runs before saving.
    return time.time()-time.monotonic()


def run_trials(sizes, resume=False, groups=False,paced=False):
    system = platform.system()
    variants = ["base","ordered","pg"]
    if system=="Linux":
        variants.insert(1,"gate")
    if groups or paced:
        check(system=="Linux","Linux only")
        variants = ["paced" if paced else "groups"]
    OUT.mkdir(parents=True,exist_ok=True)
    for n in sizes:
        for run in (1,2):
            digest = fingerprint(n,run)
            for v in variants[::1 if run==1 else -1]:
                path = OUT/f"{system}-{n}-{run}-{v}.json"
                if resume and path.exists():
                    d = json.loads(path.read_text())
                    audit(d)
                    check(d["digest"]==digest and d["variant"]==v,path)
                    continue
                print("start",path.name,flush=True)
                offset = clock_offset()
                engine = "pg-burst" if v=="pg" else "elastic"
                if v=="pg":
                    d = pg_trial(n,run,True,observe=False)
                else:
                    d = native_trial(n,run,engine,workload,service="wal-elastic",sync_policy=POLICY[v])
                    check(d["settings"]["sync_policy"]==POLICY[v],v)
                    for x in d["samples"]:
                        check(x["gate_ns"]+x["fsync_ns"]<=x["sync_ns"],x)
                    if POLICY[v]:
                        check(not d["checkpoint"]["collisions"],v)
                d.update(system=system,engine=engine,variant=v,rows=n,run=run,digest=digest)
                check(abs(clock_offset()-offset)<2,"clock jump or suspended trial")
                audit(d)
                tmp = path.with_suffix(".tmp")
                tmp.write_text(json.dumps(d)+"\n")
                tmp.replace(path)
                print("verified",path.name,d["checkpoint"].get("collisions"),flush=True)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    parser.add_argument("--resume",action="store_true")
    parser.add_argument("--groups",action="store_true")
    parser.add_argument("--paced",action="store_true")
    args = parser.parse_args()
    run_trials(args.sizes,args.resume,args.groups,args.paced)
