"""Matched burst trials. Retain setup, file input, WAL and worker timings."""
import argparse
import csv
import json
import shutil
import subprocess as sp
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep

from tools.build.build import build
from benchmarks.workloads.compare_edits import ROOT, SIZES, OPS
from benchmarks.workloads.compare_tree_wal import check
from benchmarks.workloads.managed_probe import workload
from benchmarks.workloads.managed_native import native_trial
from tools.profiling.io_watch import Watch
from tools.reporting.report_managed import validate, costs, stats

from research.storage import trial_output

OUT = trial_output(ROOT, "ingest")
PARTS = ("setup","open","stat","copy","close")


def baseline():
    # Add the same measurement points to the previous release.
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        rev = "6243fed4461d98065417462f7dd5ff1ddbd2bf25:bulk"
        archive = sp.check_output(["git","archive",rev],cwd=ROOT)
        sp.run(["tar","-xf","-"],input=archive,cwd=base,check=True)
        sp.run(["patch","-p0","-i",ROOT/"research/storage/ingest-timing.patch"],cwd=base,check=True)
        build(ROOT/".work/sdk",project=base,source=base)
        (base/"out/release/kv-bulk").replace(OUT/"before")
    # Recreate the intermediate build with the same leaf and WAL changes
    # but the original pread input path.
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        shutil.copytree(ROOT/"src",base/"src")
        shutil.copytree(ROOT/"examples",base/"examples")
        shutil.copyfile(ROOT/"naxus.toml", base/"naxus.toml")
        header = base/"src/engine/wal/tree-wal.h"
        text = header.read_text()
        guard = "if (elastic && mode == 6) insert_input(f,wire,length);\n        else "
        check(text.count(guard)==1, "input dispatch changed")
        header.write_text(text.replace(guard,"").replace('#include "src/engine/insert/input.h"\n',""))
        build(ROOT/".work/sdk",project=base,source=base)
        (base/"out/release/kv-bulk").replace(OUT/"merged")


class Observer(Watch):
    def __init__(self, pause):
        super().__init__()
        self.pause = pause

    def start(self, d):
        if self.pause:
            sleep(self.pause)
        super().start(d)


def measure(label,n,run,exe,folder):
    print(label,n,run,flush=True)
    probe = Observer(3 if label=="settled" else 0)
    d = native_trial(n,run,"elastic",workload,service="wal-elastic",binary=exe,observe=probe)
    d.update(engine="elastic",rows=n,run=run,variant=label,watch=probe.trace)
    validate(d)
    (folder/f"{label}-{n}-{run}.json").write_text(json.dumps(d)+"\n")
    for op in OPS:
        group = [x for x in d["samples"] if x["op"]==op]
        for x in group:
            check(sum(x[k+"_ns"] for k in PARTS)==x["input_ns"],x)
        x = max(group,key=lambda x:x["ns"])
        print(op,x["seq"],round(x["ns"]/1e6,3),
              {k:round(x[k+"_ns"]/1e6,3) for k in (*PARTS,"read","sync","join")},flush=True)


def report(dest,series):
    results,events,runs = [],[],[]
    for n in SIZES:
        for label in ("pg-burst","before","after","settled"):
            if series!="main" and label not in ("before","after"):
                continue
            if label=="settled" and n!=max(SIZES):
                continue
            rows = []
            for run in (1,2):
                folder = OUT/series if series!="main" else OUT
                d = json.loads((folder/f"{label}-{n}-{run}.json").read_text())
                check((d["rows"],d["run"],d.get("variant",d["engine"]))==(n,run,label),label)
                validate(d)
                variant = ("mapped" if series=="mapped" else "merged") if label=="after" else label
                runs.append(dict(variant=variant,wall_ms=d["wall_ns"]/1e6,
                                 complete_ms=d["complete_ns"]/1e6 if "complete_ns" in d else "",
                                 **costs(d)))
                for x in d["samples"]:
                    if "input_ns" in x:
                        check(sum(x[k+"_ns"] for k in PARTS)==x["input_ns"],x)
                        t = x["read_at"]
                        end = t+x["max_read_ns"]
                        overlap = 0
                        for j in d["cuts"]:
                            start = j["start"]+j["write_ns"]
                            overlap += max(0,min(end,start+j["sync_ns"])-max(t,start))
                        x["read_sync_overlap_ns"] = overlap
                    rows.append(dict(x,run=run))
            for op in OPS:
                group = sorted((x for x in rows if x["op"]==op),key=lambda x:x["ns"])
                check(len(group)==100,op)
                key = dict(rows=n,variant=variant,operation=op)
                r = dict(**key,**stats(x["ns"] for x in group))
                for run in (1,2):
                    r[f"max{run}_ms"] = max(x["ns"] for x in group if x["run"]==run)/1e6
                results.append(r)
                for rank,x in enumerate(group,1):
                    e = dict(**key,rank=rank,run=x["run"],seq=x["seq"],ms=x["ns"]/1e6)
                    for k in ("cpu","input",*PARTS,"read","max_read","read_sync_overlap","append","sync","join","launch"):
                        if k+"_ns" in x:
                            e[k+"_ms"] = x[k+"_ns"]/1e6
                    if "deferred" in x:
                        e["deferred"] = x["deferred"]
                        if x["io_ok"]:
                            e["disk_read_bytes"] = x["disk_read"]
                            e["disk_write_bytes"] = x["disk_write"]
                    events.append(e)
                print(n,label,op,*[round(r[k+"_ms"],3) for k in ("median","p95","p99","max")])
    dest.mkdir(parents=True,exist_ok=True)
    prefix = "ingest-"+series if series!="main" else "ingest"
    for name,data in (("times",results),("runs",runs),("events",events)):
        with (dest/f"{prefix}-{name}.csv").open("w",newline="") as f:
            w = csv.DictWriter(f,list(dict.fromkeys(k for x in data for k in x)),lineterminator="\n")
            w.writeheader()
            w.writerows(data)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("variants",nargs="+",choices=("before","settled","after","report","baseline"))
    p.add_argument("--series",choices=("main","repeat","mapped"),default="main")
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    p.add_argument("--sizes",type=int,nargs="+",choices=SIZES,default=SIZES)
    p.add_argument("--runs",type=int,nargs="+",choices=(1,2),default=(1,2))
    args = p.parse_args()
    folder = OUT/args.series if args.series!="main" else OUT
    folder.mkdir(exist_ok=True,parents=True)
    if args.variants==["baseline"]:
        baseline()
        raise SystemExit
    if args.variants==["report"]:
        report(args.dest,args.series)
        raise SystemExit
    if {"report","baseline"}.intersection(args.variants):
        p.error("report and baseline run separately")
    if "settled" in args.variants and (args.series != "main" or args.sizes != [max(SIZES)]):
        p.error("settled is only used for --series main --sizes 10000000")
    if args.series!="mapped" and "after" in args.variants:
        if not (OUT/"merged").is_file():
            p.error("build the pread control first")
    for run in args.runs:
        for n in args.sizes:
            for label in args.variants[::1 if run==1 else -1]:
                exe = OUT/"before" if label in ("before","settled") else None
                if label=="after" and args.series!="mapped":
                    exe = OUT/"merged"
                measure(label,n,run,exe,folder)
