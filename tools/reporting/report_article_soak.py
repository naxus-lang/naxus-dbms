"""Build per-run tables from audited JSON results, without rerunning the benchmarks."""
import argparse
import csv
import json
from math import ceil
from pathlib import Path
from statistics import median
from tools.build.build import ROOT
from tools.reporting.report_tree_wal import stats


def article_rows(sizes, rounds, epochs, original=False):
    prefix = "" if original else "checked-"
    for n in sizes:
        path = ROOT/"out/article-soak"/f"{prefix}{n}-{rounds}-{epochs}.json"
        data = json.loads(path.read_text())
        if len(data) != epochs:
            raise ValueError(f"incomplete {path}")
        for engine in ("nx","pg"):
            for i, batch in enumerate(data+([None] if epochs > 1 else [])):
                series = [d[engine] for d in ([batch] if batch else data)]
                samples = [x for d in series for x in d["samples"]]
                if len(samples) != (rounds-min(500,rounds//10))*len(series):
                    raise ValueError("missing samples")
                elapsed = sum(d["elapsed"] for d in series)/1e9
                mem = [x for d in series for x in d["memory"]]
                for k,op in enumerate(("commit","query")):
                    yield dict(rows=n,engine=engine,epoch=i+1 if batch else "all",op=op,
                               **stats(x[k] for x in samples),elapsed_s=elapsed,
                               pairs_s=len(samples)/elapsed,
                               restart_ms=median(d["restart"] for d in series)/1e6,
                               **{key+"_max_mib":max(m[key] for m in mem)/2**20
                                  for key in ("rss","footprint","worker_rss")})


def kv_rows():
    for tag in ("platform","regression","ca0649c","04a37ce","working"):
        folder = ROOT/"out"
        if tag in ("platform","regression"):
            paths = [folder/tag/f"Darwin-100000-{j}-elastic.json" for j in (1,2)]
        else:
            paths = [folder/"kv-attribution"/f"{tag}-{j}.json" for j in range(12)]
        runs = [json.loads(p.read_text()) for p in paths]
        for i, batch in enumerate(runs+[None]):
            for op in ("insert","update","delete"):
                xs = sorted((x for d in ([batch] if batch else runs)
                             for x in d["samples"] if x["op"]==op),key=lambda r:r["ns"])
                p99 = xs[ceil(.99*len(xs))-1]
                parts = ("input_ns","read_ns","sync_ns","append_ns","launch_ns","join_ns")
                def residual(x):
                    return x["ns"]-sum(x[k] for k in parts)
                yield dict(build=tag,trial=i+1 if batch else "all",op=op,
                           **stats(x["ns"] for x in xs),
                           **{k[:-3]+"_median_ms":median(x[k] for x in xs)/1e6
                              for k in ("cpu_ns",*parts)},
                           residual_median_ms=median(map(residual,xs))/1e6,
                           p99_seq=p99["seq"],p99_launch_ms=p99["launch_ns"]/1e6,
                           p99_sync_ms=p99["sync_ns"]/1e6,p99_residual_ms=residual(p99)/1e6,
                           launches=sum(x["launch_ns"]>0 for x in xs))


def write(path, rows):
    data = list(rows)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, data[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out",type=Path,default=ROOT/"out/article-soak")
    p.add_argument("--sizes",type=int,nargs="+",default=[100000,1000000,10000000])
    p.add_argument("--rounds",type=int,default=30000)
    p.add_argument("--epochs",type=int,default=4)
    p.add_argument("--original",action="store_true",help="load the initial series before isolating audit WAL")
    p.add_argument("--kv",action="store_true")
    a = p.parse_args()
    a.out.mkdir(parents=True,exist_ok=True)
    if a.kv:
        write(a.out/"kv-attribution.csv",kv_rows())
    else:
        write(a.out/"article-soak.csv",article_rows(a.sizes,a.rounds,a.epochs,a.original))
