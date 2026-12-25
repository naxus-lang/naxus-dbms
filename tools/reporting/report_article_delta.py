"""Summarize paired diagnostics by ranking complete client observations."""
import argparse
import json
from math import ceil
from statistics import mean, median

from tools.profiling.article_delta_profile import OUT, OPS, PHASES, require, write


def report(size, tag, rounds):
    data = json.loads((OUT/f"profile-{size}-{tag}-{rounds}.json").read_text())
    require(len(data)==2, "incomplete pair")
    for index,op in enumerate(OPS):
        sample = [x[index] for trial in data for x in trial["nx"]]
        require(len(sample)==2*(rounds-min(250,rounds//10)), op)
        rows = sorted(sample)
        for r in rows:
            require(len(r)==1+len(PHASES) and min(r)>=0 and sum(r[1:])==r[0], "timing")
        k = ceil(.99*len(rows))-1
        def component(r,name):
            return r[1+PHASES.index(name)]
        def less(*names):
            return sorted(r[0]-sum(component(r,n) for n in names) for r in rows)[k]/1000
        # Compare equal numbers of actual requests around p50 and p99.
        radius = len(rows)//200
        def window(mid):
            return rows[mid-radius:mid+radius+1]
        mid, slow = window(ceil(len(rows)/2)-1), window(k)
        require(len(mid)==len(slow), "window")
        differences = {}
        for j,phase in enumerate(("total",*PHASES)):
            differences[phase+"_diff_us"] = round((mean(x[j] for x in slow)-mean(x[j] for x in mid))/1000,3)
        yield dict(rows=size,layout=tag,operation=op,trials=len(rows),window=len(mid),
                   median_us=median(r[0] for r in rows)/1000,p99_us=rows[k][0]/1000,
                   less_index_us=less("index"),less_read_us=less("read"),
                   less_wal_sync_us=less("wal_sync"),less_data_sync_us=less("data_sync"),
                   less_publish_us=less("publish_other","head_sync","rename","dir_sync"),
                   **differences)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--sizes",type=int,nargs="+",default=[1000000,10000000])
    p.add_argument("--rounds",type=int,default=5000)
    a=p.parse_args()
    write(OUT/f"p99-{a.rounds}.csv",(r for n in a.sizes for tag in ("rebuild","delta")
                                   for r in report(n,tag,a.rounds)))
