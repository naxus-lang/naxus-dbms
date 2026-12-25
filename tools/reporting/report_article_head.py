"""Report update p99 ranks and matched phases without summing percentiles."""
import argparse
from collections import Counter
import json
from math import ceil
from pathlib import Path
from statistics import median

from research.experiments.article_head_bench import ARMS, OUT, PHASES, TRACE, require, write

SYNC = ("wal_sync","data_sync","head_sync","dir_sync","reset_sync")
IDX = [PHASES.index(k) for k in SYNC]


def pct99(values):
    return sorted(values)[ceil(.99*len(values))-1]


def counts(n,name,build,series):
    ordered = sorted(series)
    slow = Counter(e for ns,e in series if ns>=10_000_000)
    return dict(rows=n,arm=name,build=build,trials=len(series),
                p99_us=pct99(ordered)[0]/1000,
                **{f"ge_{k}ms":sum(ns>=k*1e6 for ns,_ in series) for k in (1,7,8,10,15)},
                ge_10ms_by_epoch=" ".join(str(slow[e]) for e in range(1,9)))


def phase_stats(n,name,measurements):
    # The same row supplies the elapsed time and every phase.
    measurements.sort(key=lambda x:x[0])
    times = [x[0] for x in measurements]
    rank = ceil(len(times)*.99)
    for elapsed,parts,cpu,_,_ in measurements:
        require(sum(parts)==elapsed and len(cpu)==5,"invalid phase accounting")
    def total_sync(x):
        return sum(x[1][j] for j in IDX)
    for category,records in (("all",measurements),("p99",measurements[rank-1:rank]),
                             ("tail",measurements[rank:]),("ge10ms",[x for x in measurements if x[0]>=1e7])):
        if not records:
            continue
        dominant = Counter(PHASES[x[1].index(max(x[1]))] for x in records)
        yield dict(rows=n,arm=name,group=category,count=len(records),
                   median_us=median(x[0] for x in records)/1000,
                   sync_us=median(map(total_sync,records))/1000,
                   sync_cpu_us=median(sum(x[2]) for x in records)/1000,
                   sync_majority=sum(total_sync(x)*2>x[0] for x in records),
                   multiple_3ms_syncs=sum(sum(x[1][j]>=3e6 for j in IDX)>=2 for x in records),
                   without_sync_p99_us=pct99([x[0]-total_sync(x) for x in records])/1000,
                   data_bytes_max=max(x[3] for x in records),head_bytes_max=max(x[4] for x in records),
                   **{k+"_us":median(x[1][i] for x in records)/1000 for i,k in enumerate(PHASES)},
                   **{k+"_longest":dominant[k] for k in PHASES})


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rounds",type=int,default=100)
    p.add_argument("--sizes",nargs="+",type=int,default=[100000,1000000,10000000])
    p.add_argument("--history",type=Path,help="earlier article_commit_probe rotated JSON")
    args = p.parse_args()
    counts_rows,phases,placements = [],[],[]
    if args.history:
        old = json.loads(args.history.read_text())
        require(len(old)==72 and all(len(t["all"])==50 for t in old),"expected 8x9x50")
        for name in old[0]:
            counts_rows.append(counts(10000000,name,"history",
                                [(s[1],1+b//9) for b,t in enumerate(old) for s in t[name]]))
    for n in args.sizes:
        data = json.loads((OUT/f"{n}-{args.rounds}.json").read_text())
        require([(x["epoch"],x["block"]) for x in data]==[(e,b) for e in range(8) for b in range(10)],
                "incomplete trial")
        for name in ARMS:
            for traced in (False,True):
                runs = [x for x in data if TRACE[x["epoch"]]==traced]
                series = [(v[1],x["epoch"]+1) for x in runs for v in x["times"][name]]
                require(len(series)==40*args.rounds,"incomplete updates")
                counts_rows.append(counts(n,name,"profile" if traced else "release",series))
                if name=="pg":
                    continue
                if traced:
                    samples = [s for x in runs for s in x["updates"][name]]
                    require([s[0] for s in samples]==[s[0] for s in series],"latency mismatch")
                    phases.extend(phase_stats(n,name,samples))
                for r in range(4):
                    times = [s for x in runs if x["epoch"]//2==r for s in x["times"][name]]
                    placements.append(dict(rows=n,arm=name,build="profile" if traced else "release",
                           copy=1+(ARMS.index(name)+r)%4,epoch=1+next(x["epoch"] for x in runs if x["epoch"]//2==r),
                           updates=len(times),update_p99_us=pct99([x[1] for x in times])/1000,
                           query_p99_us=pct99([x[3] for x in times])/1000,
                           query_median_us=median(x[3] for x in times)/1000))
    write(OUT/"phases.csv",phases)
    write(OUT/"updates.csv",counts_rows)
    write(OUT/"placements.csv",placements)


if __name__=="__main__":
    main()
