"""Aggregate the two NXA sessions by request, order, store, and time block."""
import argparse
import csv
import json
from math import ceil
from statistics import mean, median

from research.experiments.article_sync_probe import OUT, require
from benchmarks.workloads.article_index_bench import OPS
from tools.reporting.report_article_soak import write

def p99(xs):
    return sorted(xs)[ceil(len(xs)*.99)-1]


def sync(trace):
    return sum(trace[1:31:6])


def describe(n,label,group,data):
    for op in range(3):
        pairs=[(r[-1][0][op],r[-1][1][op]) for r in data]
        for a,b in pairs:
            require(len(a)==len(b)==33 and a[31]==b[31]==0,"incomplete trace")
            for i in (4,10,16):
                require(a[i:i+3]==b[i:i+3] and a[i]>0 and a[i+1]>0,"unmatched writes")
        diffs=[sync(b)-sync(a) for a,b in pairs]
        for k,version in enumerate(("rebuild","delta")):
            ts=sorted((p[k] for p in pairs),key=sync)
            wall=list(map(sync,ts))
            near=ts[ceil(.985*len(ts))-1:ceil(.995*len(ts))]
            by_ack=sorted(ts)
            radius=max(1,len(ts)//200)
            center=ceil(.99*len(ts))
            ack_window=by_ack[center-radius:center+radius]
            slow=[t for t in ts if sync(t)>1_000_000]
            stats=dict(sync_median=median(wall),sync_p95=wall[ceil(.95*len(ts))-1],
                       sync_p99=p99(wall),sync_mean=mean(wall),sync_max=wall[-1],
                       paired_delta_median=median(diffs),ack_p99=p99([t[0] for t in ts]),
                       ack_window_sync=mean(map(sync,ack_window)),
                       near_wall=mean(map(sync,near)),near_cpu=mean(sum(t[2:31:6]) for t in near),
                       gate_p99=p99([sum(t[3:31:6]) for t in ts]),
                       slow_wall=mean(map(sync,slow)) if slow else 0,
                       slow_cpu=mean(sum(t[2:31:6]) for t in slow) if slow else 0)
            for j,role in enumerate(("wal","data","head","dir","reset")):
                stats[role+"_p99"]=p99([t[1+6*j] for t in ts])
                stats[role+"_near"]=mean(t[1+6*j] for t in near)
            result={key+"_us":round(value/1000,4) for key,value in stats.items()}
            yield dict(rows=n,load=label,group=group,op=OPS[op],version=version,
                       count=len(ts),**result,over_1ms=len(slow),
                       write_calls=sum(sum(t[5:18:6]) for t in ts),
                       write_bytes=sum(sum(t[4:17:6]) for t in ts))


def groups(data):
    yield "all",data
    for epoch in range(4):
        yield f"epoch{epoch+1}",[r for r in data if r[1]==epoch]
    for j,name in [(2,"swap"),(3,"lead")]:
        for k in (0,1):
            yield name+str(k),[r for r in data if r[j]==k]


def report(sizes,rounds,reads,pg=False):
    suffix="pg" if pg else str(int(reads))
    stats,blocks=[],[]
    for n in sizes:
        raw=json.loads((OUT/f"{n}-{rounds}-{suffix}.json").read_text())
        require([r[0] for r in raw]==list(range(rounds*4)),"incomplete series")
        data=[r for r in raw if r[0]%rounds>=100]
        for stress in range(1+bool(reads)):
            label="pg" if pg else "base"
            if reads:
                label={1:"random_read",2:"sync_write",3:"burst",4:"serial"}[reads] if stress else "idle"
            chosen=[r for r in data if r[4]==stress]
            for name,subset in groups(chosen):
                if subset:
                    stats.extend(describe(n,label,name,subset))
            for i in range(0,len(chosen),100):
                batch=chosen[i:i+100]
                require(batch[-1][0]==batch[0][0]+99,"block")
                probe=[r[5] for r in batch if r[5] is not None]
                rec=dict(rows=n,load=label,epoch=batch[0][1]+1,start=batch[0][0],
                         sentinel_max_us=max(probe)/1000,sentinel_median_us=median(probe)/1000)
                for k,version in enumerate(("rebuild","delta")):
                    series=[sync(x) for r in batch for x in r[-1][k][:3]]
                    rec[version+"_p99_us"]=p99(series)/1000
                    rec[version+"_over_1ms"]=sum(x>1_000_000 for x in series)
                    rec[version+"_query_p99_us"]=p99([r[-1][k][3] for r in batch])/1000
                blocks.append(rec)
    stem=f"{rounds}-{suffix}.csv"
    write(OUT/("sync-"+stem),stats)
    write(OUT/("blocks-"+stem),blocks)


def combined(rounds):
    for prefix in ("sync","blocks"):
        table=[]
        for suffix,experiment in (("0","base"),("pg","pg"),("1","reads"),("2","writes"),
                                  ("3","bursts"),("4","serial")):
            with (OUT/f"{prefix}-{rounds}-{suffix}.csv").open() as f:
                table.extend(dict(experiment=experiment,**r) for r in csv.DictReader(f))
        write(OUT/f"{prefix}.csv",table)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--sizes",nargs="+",type=int,default=[1000000,10000000])
    p.add_argument("--rounds",type=int,default=2500)
    load=p.add_mutually_exclusive_group()
    load.add_argument("--reads",action="store_true")
    load.add_argument("--writes",action="store_true")
    load.add_argument("--pg",action="store_true")
    load.add_argument("--bursts",action="store_true")
    load.add_argument("--serial",action="store_true")
    load.add_argument("--combine",action="store_true")
    a=p.parse_args()
    if a.combine:
        combined(a.rounds)
    else:
        mode=4 if a.serial else 3 if a.bursts else 2 if a.writes else int(a.reads)
        report(a.sizes,a.rounds,mode,a.pg)
