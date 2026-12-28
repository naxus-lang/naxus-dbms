"""Three-scale update WAL comparison and paired 100k state controls."""
import argparse
import csv
import json
import os
import shutil
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory

from tools.build.build import build, ROOT
from benchmarks.workloads.compare_edits import base, native, continuous, payload, wire, OPS, SIZES
from benchmarks.workloads.compare_tree_wal import check, client, verify_stream
from tools.profiling.io_watch import Watch
from benchmarks.workloads.managed_native import native_trial
from benchmarks.workloads.managed_probe import workload
from tools.reporting.report_managed import validate, stats, costs

from research.storage import trial_output

OUT = trial_output(ROOT, "update")
VERSIONS = {"original":"6243fed4461d98065417462f7dd5ff1ddbd2bf25",
            "prior":"a3d45ef63dddd0eb22c4132ecd20c0ed199a4e79"}
EXE = {"original":OUT/"original","prior":OUT/"prior","new":ROOT/"out/release/kv-bulk"}
PARTS = ("cpu","setup","open","stat","copy","close","input","read","max_read",
         "append","header","payload","combined","sync","join","launch")


def controls():
    for name,rev in VERSIONS.items():
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            files = sp.check_output(["git","archive",rev+":bulk"],cwd=ROOT)
            sp.run(["tar","-xf","-"],input=files,cwd=d,check=True)
            patch = "ingest-timing.patch" if name=="original" else "update-timing.patch"
            sp.run(["patch","-p0","-i",ROOT/"research/storage"/patch],cwd=d,check=True)
            build(ROOT/".work/sdk",project=d,source=d)
            (d/"out/release/kv-bulk").replace(EXE[name])


def verify(d):
    validate(d)
    if d["engine"]=="pg-burst":
        return
    for x in d["samples"]:
        check(sum(x[k+"_ns"] for k in ("setup","open","stat","copy","close"))==x["input_ns"],x)
        # Binaries with allocation diagnostics also join delete records.
        combined = x["op"]=="insert" or (d["variant"]=="new" and
                     (x["op"]=="update" or "reserve_target" in d["settings"]))
        check(x["wal_calls"] >= (1 if combined else 2),x)
        check((x["header_ns"]==x["payload_ns"]==0) if combined else x["combined_ns"]==0,x)
        check(x["header_ns"]+x["payload_ns"]+x["combined_ns"]<=x["append_ns"],x)


def measure(recheck=False):
    runs = range(3,9) if recheck else (1,2)
    sizes = (min(SIZES),) if recheck else SIZES
    for run in runs:
        for n in sizes:
            for name in (("prior","new") if run%2 else ("new","prior")):
                print("start",name,n,run,flush=True)
                watch = Watch()
                d = native_trial(n,run,"elastic",workload,service="wal-elastic",
                                 binary=EXE[name],observe=watch)
                d.update(engine="elastic",variant=name,rows=n,run=run,watch=watch.trace)
                verify(d)
                (OUT/f"{name}-{n}-{run}.json").write_text(json.dumps(d)+"\n")
                print("verified",name,n,run,flush=True)


def isolate(d,run,name,scene):
    n = min(SIZES)
    src,batch,result = d/"base",d/"batch",d/"result"
    base(src,n)
    native(d,"load-reuse",src,result)
    edits,records = {},[]
    env = {k:v for k,v in os.environ.items() if not k.startswith(("NX_WAL_","NX_INDEX_","NX_BULK_"))}
    watch = Watch()
    with client(d,result,"wal-elastic",EXE[name],env) as c:
        watch.start(d)
        for op in (("update",) if scene=="alone" else ("insert","update")):
            if scene=="drained" and op=="update":
                check(c.request(9)["pending"]==0,"checkpoint")
            for i,_,keys in continuous(min(SIZES),op,run+100*(op=="update")):
                changes = payload(op,keys)[1]
                edits.update(changes)
                batch.write_bytes(wire(changes))
                x = c.request(7 if op=="update" else 6)
                if op=="insert":
                    n += len(changes)
                check(x["rows"]==n,x)
                if op=="update":
                    records.append(dict(run=run,variant=name,scene=scene,index=i+1,**x))
        c.request(9)
        watch.stop()
    with client(d,result,"wal-elastic",EXE[name],env) as c:
        check(not c.initial["replayed"] and c.request(3)["rows"]==n,"restart")
    verify_stream(src,result,edits)
    return records


def small():
    import itertools
    for run,order in enumerate(itertools.permutations(EXE),3):
        for scene in ("alone","live","drained"):
            for name in order:
                with TemporaryDirectory() as tmp:
                    rows = isolate(Path(tmp),run,name,scene)
                (OUT/f"{scene}-{name}-{run}.json").write_text(json.dumps(rows)+"\n")
            print("verified",run,scene,flush=True)


def ablate():
    # Restore only the two-write update branch in a temporary build.
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copytree(ROOT/"src",project/"src")
        shutil.copytree(ROOT/"examples",project/"examples")
        shutil.copyfile(ROOT/"naxus.toml", project/"naxus.toml")
        header = project/"src/engine/wal/tree-wal.h"
        text = header.read_text()
        guard = "else if (elastic && mode == 7) {"
        check(text.count(guard)==1,"unexpected WAL dispatch")
        header.write_text(text.replace(guard,"else if (0) {"))
        build(ROOT/".work/sdk",project=project,source=project)
        sustain("ablate",{"split":project/"out/release/kv-bulk","new":EXE["new"]})


def sustain(scene="stress",binaries=None):
    # Keep replacing the same population, without a pause between 50-batch series.
    if binaries is None:
        binaries = {name:EXE[name] for name in ("prior","new")}
    order = tuple(binaries)
    for run,sequence in enumerate((order,order[::-1]),1):
        for name in sequence:
            with TemporaryDirectory() as tmp:
                d = Path(tmp)
                src,batch,result = d/"base",d/"batch",d/"result"
                n = min(SIZES)
                base(src,n)
                native(d,"load-reuse",src,result)
                records,edits = [],{}
                with client(d,result,"wal-elastic",binaries[name]) as c:
                    for turn in range(10):
                        for _,_,keys in continuous(n,"update",1000*run+turn):
                            changes = [(k,v[:8]+bytes([turn])*504) for k,v in payload("update",keys)[1]]
                            edits.update(changes)
                            batch.write_bytes(wire(changes))
                            m = c.request(7)
                            check(m["rows"]==n and m["seq"]==len(records)+1,m)
                            records.append(dict(run=run,variant=name,**m))
                    cp = c.request(9)
                with client(d,result,"wal-elastic",binaries[name]) as fresh:
                    check(not fresh.initial["replayed"] and fresh.request(3)["rows"]==n,"restart")
                verify_stream(src,result,edits)
                (OUT/f"{scene}-{name}-{run}.json").write_text(json.dumps(
                    dict(samples=records,checkpoint=cp,cuts=c.jobs))+"\n")
                print("verified",scene,name,run,flush=True)


def save(dest,name,rows):
    with (dest/f"update-{name}.csv").open("w",newline="") as stream:
        out = csv.DictWriter(stream,list(dict.fromkeys(k for row in rows for k in row)),lineterminator="\n")
        out.writeheader()
        out.writerows(rows)


def report(dest):
    dest.mkdir(exist_ok=True,parents=True)
    times,events,resources = [],[],[]
    def describe(group,n,scene,name,op):
        key = dict(scene=scene,rows=n,variant=name,operation=op)
        ordered = sorted(group,key=lambda x:x["ns"])
        row = dict(**key,**stats(x["ns"] for x in group))
        if name!="pg-burst":
            for k in ("cpu","input","read","append","sync","launch","join"):
                dist = stats(x[k+"_ns"] for x in group)
                for p in ("median_ms","p99_ms","max_ms"):
                    row[k+"_"+p] = dist[p]
            row["over_100ms"] = sum(x["ns"]>=100000000 for x in group)
            if "wal_calls" in group[0]:
                row["calls"] = sum(x["wal_calls"] for x in group)
            row["switches"] = sum(x["launch_ns"]>0 for x in group)
        times.append(row)
        for rank,x in enumerate(ordered,1):
            event = dict(**key,rank=rank,run=x["run"],seq=x.get("index",x["seq"]),ms=x["ns"]/1e6)
            for k in PARTS:
                if k+"_ns" in x:
                    event[k+"_ms"] = x[k+"_ns"]/1e6
            for k in ("wal_calls","wal_bytes","deferred","disk_read","disk_write"):
                if k in x:
                    event[k] = x[k]
            events.append(event)
        print(n,scene,name,op,*[round(row[k+"_ms"],3) for k in ("median","p95","p99","max")])
    for n in SIZES:
        for name in ("pg-burst","prior","new"):
            rows = []
            for run in (1,2):
                d = json.loads((OUT/f"{name}-{n}-{run}.json").read_text())
                check((d["rows"],d["run"],d.get("variant",d["engine"]))==(n,run,name),name)
                verify(d)
                resources.append(dict(variant=name,wall_ms=d["wall_ns"]/1e6,
                                      complete_ms=d["complete_ns"]/1e6 if "complete_ns" in d else "",
                                      **costs(d)))
                rows.extend(dict(x,run=run) for x in d["samples"])
            for op in OPS:
                describe([x for x in rows if x["op"]==op],n,"mixed",name,op)
    for name in ("prior","new"):
        n = min(SIZES)
        rows = []
        for run in range(3,9):
            d = json.loads((OUT/f"{name}-{n}-{run}.json").read_text())
            check((d["rows"],d["run"],d["variant"])==(n,run,name),name)
            verify(d)
            rows.extend(dict(x,run=run) for x in d["samples"])
        for op in OPS:
            describe([x for x in rows if x["op"]==op],n,"recheck",name,op)
    for scene in ("alone","live","drained","stress"):
        for name in EXE:
            stress = scene=="stress"
            if stress and name=="original":
                continue
            rows = []
            for run in ((1,2) if stress else range(3,9)):
                d = json.loads((OUT/f"{scene}-{name}-{run}.json").read_text())
                group = d["samples"] if stress else d
                check(len(group)==(500 if stress else 50) and
                      all(x["mode"]==7 and x["run"]==run and x["variant"]==name for x in group),name)
                rows.extend(group)
            describe(rows,min(SIZES),scene,name,"update")
    for name in ("split","new"):
        rows = []
        for run in (1,2):
            d = json.loads((OUT/f"ablate-{name}-{run}.json").read_text())
            check(len(d["samples"])==500 and all(x["variant"]==name and x["run"]==run
                  and x["mode"]==7 for x in d["samples"]),name)
            rows.extend(d["samples"])
        describe(rows,min(SIZES),"ablate",name,"update")
    # Export the timing breakdown from the previous 300-request study
    # when the original local logs are still available.
    previous = ROOT/"out/ingest/small"
    old = []
    for label in ("before","mapped"):
        for run in range(3,9):
            path = previous/f"{label}-100000-{run}.json"
            if not path.exists():
                continue
            d = json.loads(path.read_text())
            validate(d)
            old.extend(dict(variant=label,run=run,seq=x["seq"],
                            **{k:v for k,v in x.items() if k=="ns" or k.endswith("_ns")})
                       for x in d["samples"] if x["op"]=="update")
    if len(old)==600:
        save(dest,"history",old)
    save(dest,"times",times)
    save(dest,"events",events)
    save(dest,"runs",resources)


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=("controls","small","measure","recheck","sustain","ablate","report"))
    p.add_argument("--dest",type=Path,default=ROOT/"out/reports")
    args = p.parse_args()
    OUT.mkdir(exist_ok=True,parents=True)
    if args.action=="recheck":
        measure(True)
    elif args.action=="report":
        report(args.dest)
    else:
        {"controls":controls,"small":small,"measure":measure,"sustain":sustain,"ablate":ablate}[args.action]()
