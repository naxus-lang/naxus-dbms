"""Join diagnostic records to the validated article benchmark by transaction."""
import csv
import json
from pathlib import Path
from statistics import median
import sys

from report_wal import results, SIZES, OPS, LAYOUTS, eq


def samples(path, n, name, reopens):
    with (path/f"{n}.csv").open() as f:
        edits = [r for r in csv.DictReader(f) if r["phase"]=="edit" and r["engine"]==name]
    with (path/f"{n}-{name}.trace").open() as f:
        trace = list(csv.reader(f))
    boots = [list(map(int,r[1:])) for r in trace if r[0]=="boot"]
    tx = [list(map(int,r[1:])) for r in trace if r[0]=="tx"]
    meta = json.loads((path/f"{n}.json").read_text())
    eq(len(boots),3)
    eq(len(tx),366+meta["reopen"][name]["replayed"])
    tail = tx[366:]
    eq([t[:2] for t in tail],[[i,1] for i in range(367-len(tail),367)])
    eq(len(edits),366)
    for i,(r,t) in enumerate(zip(edits,tx[:366],strict=True)):
        seq,replay,a,b,c,key,row,mk,mr,v,p,l,s,e,cpu,minor,major = t
        eq((seq,replay,r["op"],int(r["trial"])),(i+1,0,OPS[i%3],i//3-2))
        ns = int(r["ns"])
        merge = v-c-key-row
        if min(b-a,c-b,key,row,merge,p-v,l-p,s-l,e-s,ns-e+a+1000)<0:
            raise ValueError(t)
        if i>=6:
            yield dict(seq=seq,op=r["op"],round=int(r["trial"])+1,ns=ns,
                       input=b-a,touch=c-b,key=key,row=row,max_key=mk,max_row=mr,
                       other_validation=merge,prepare=p-v,append=l-p,sync=s-l,apply=e-s,
                       cpu=cpu,minor=minor,major=major,overlap=int(r["overlapping"]),
                       reap=int(r["auto_flush_ns"]))
    start,pages,log,done = boots[1]
    reopens.append(dict(run=path.name,rows=n,engine=name,records=len(tail),
                        base_pages_ms=(pages-start)/1e6,log_open_ms=(log-pages)/1e6,
                        replay_ms=(done-log)/1e6,touch_ms=sum(r[4]-r[3] for r in tail)/1e6,
                        key_ms=sum(r[5] for r in tail)/1e6,row_ms=sum(r[6] for r in tail)/1e6,
                        cpu_ms=sum(r[14] for r in tail)/1e6,major=sum(r[16] for r in tail),
                        clean_ms=(boots[2][-1]-boots[2][0])/1e6))


def report(path, sizes, reopens):
    for n in sizes:
        list(results(path,n))  # validate timing, order, answers, checkpoint contents
        for name in LAYOUTS:
            times = list(samples(path,n,name,reopens))
            for op in OPS:
                group = sorted((r for r in times if r["op"]==op),key=lambda r:r["ns"])
                eq(len(group),120)
                for rank,record in [("median",None),("p99",group[118]),("max",group[-1])]:
                    row = dict(run=path.name,rows=n,engine=name,op=op,rank=rank)
                    for k in group[0]:
                        if k=="op":
                            continue
                        val = record[k] if record else median(r[k] for r in group)
                        if k in ("seq","round","overlap"):
                            row[k] = val if record else ""
                        elif k in ("minor","major"):
                            row[k] = val
                        else:
                            row[("total" if k=="ns" else k)+"_ms"] = val/1e6
                    yield row


if __name__=="__main__":
    base,dest = map(Path,sys.argv[1:])
    reopens = []
    rows = [*report(base/"diagnostic",SIZES,reopens),*report(base/"pretouch",SIZES[-1:],reopens)]
    for name,records in [("trace",rows),("reopen",reopens)]:
        with (dest/f"tree-wal-article-{name}.csv").open("w",newline="") as f:
            writer = csv.DictWriter(f,records[0].keys(),lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)
