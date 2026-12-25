"""Keep the same database open for 40 mixed cycles, then restart and audit."""
import argparse
from hashlib import sha256
import json
import platform
from random import Random
import struct

from benchmarks.workloads.compare_edits import BATCH, SERIES, OPS, wire
from research.wal.sync_probe import clock_offset, POLICY, OUT, SIZES, check, native_trial, pg_trial

CYCLES = 40


def continuous_session(n,run,batch,apply,verify):
    # Reuse a distributed set so the row count and reference model stay
    # bounded. Change both order and values each cycle. Each insert is
    # removed by its key, in a separately shuffled order.
    rng = Random(290125+run)
    keys = rng.sample(range(1,n+1),BATCH*SERIES)
    odd = [2*k-1 for k in keys]
    even = [2*k for k in keys]
    samples,expected = [],{}
    count = n
    for cycle in range(CYCLES):
        digest = sha256()
        for j,op in enumerate(OPS):
            pool = even if j==1 else odd
            rng.shuffle(pool)
            for i in range(SERIES):
                part = pool[i*BATCH:(i+1)*BATCH]
                changes = [(k,b"" if j==2 else struct.pack(">QQ",k,cycle+1)+bytes([105+j])*496)
                           for k in part]
                if j==1:
                    expected.update(changes)
                buf = wire(changes)
                digest.update(buf)
                batch.write_bytes(buf)
                row = apply(j,op)
                count += [BATCH,0,-BATCH][j]
                tx = len(samples)+1
                check(row.get("rows",count)==count and row.pop("seq",tx)==tx,row)
                samples.append(dict(op=op,tx=tx,cycle=cycle+1,seq=cycle*SERIES+i+1,**row))
        samples[-1]["digest"] = digest.hexdigest()
        print("cycle",n,cycle+1,len(samples),flush=True)
    return samples,expected


def validate_long(d):
    rows = d["samples"]
    check(len(rows)==CYCLES*SERIES*3,"length")
    for i,x in enumerate(rows):
        check(x["op"]==OPS[i//SERIES%3] and x["tx"]==i+1 and x["cycle"]==i//(3*SERIES)+1,x)
    if d["variant"]=="pg":
        check(d["pg"].startswith("PostgreSQL 19.0 ") and
              d["pg"].endswith("|on|fsync|on|on|on"),d["pg"])
    else:
        policy = POLICY[d["variant"]]
        check(d["settings"]["sync_policy"]==policy,"policy")
        check(not policy or not d["checkpoint"]["collisions"],"gate")
        check(d["clean"]["seq"]==len(rows) and d["clean"]["replayed"]==0 and
              d["cuts"][-1]["cut"]==len(rows) and d["scan"]["rows"]==d["rows"],"restart")
        check(all(x["gate_ns"]+x["fsync_ns"]<=x["sync_ns"] for x in rows),"sync")


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--resume",action="store_true")
    p.add_argument("--sizes",nargs="+",type=int,choices=SIZES,default=SIZES)
    p.add_argument("--variants",nargs="+",choices=("ordered","pg","base","groups","paced"),default=("ordered","pg","base"))
    p.add_argument("--repeat",action="store_true",help="independent 10M Ubuntu control, base then paced")
    args = p.parse_args()
    if args.repeat:
        check(platform.system()=="Linux","Ubuntu only")
        args.sizes = (max(SIZES),)
        args.variants = ("base","paced")
        OUT = OUT/"repeat"
    OUT.mkdir(parents=True,exist_ok=True)
    system = platform.system()
    for n in args.sizes:
        for v in args.variants:
            path = OUT/f"{system}-{n}-long-{v}.json"
            if args.resume and path.exists():
                validate_long(json.loads(path.read_text()))
                continue
            print("start",path.name,flush=True)
            offset = clock_offset()
            if v=="pg":
                d = pg_trial(n,1,True,observe=False,workload=continuous_session)
            else:
                d = native_trial(n,1,"elastic",continuous_session,service="wal-elastic",sync_policy=POLICY[v])
            d.update(system=system,variant=v,rows=n,run=1,engine="pg-burst" if v=="pg" else "elastic")
            check(abs(clock_offset()-offset)<2,"clock jump or suspended trial")
            validate_long(d)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(d)+"\n")
            tmp.replace(path)
            print("verified",path.name,flush=True)
