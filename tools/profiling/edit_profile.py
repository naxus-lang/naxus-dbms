"""Time reads and writes within the edit phase in a separate instrumented build."""
import argparse
import csv
import json
from pathlib import Path
import shutil
import statistics
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tools.profiling.append_profile import PHASES
from tools.build.build import build, ROOT
from benchmarks.workloads.compare_edits import (base, operations, continuous, payload, wire, verify_all, SIZES,
                           OPS, BATCH, REPS, SERIES, stored_bytes)
from benchmarks.workloads.compare import identical


def profile(sdk, modes, replay=None, run=1):
    with TemporaryDirectory(prefix="nxedit-", dir="/private/tmp") as tmp:
        root = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", root/"naxus.toml")
        shutil.copytree(ROOT/"src", root/"src")
        build(sdk, project=root, profile=True)
        exe = root/"out/release/kv-bulk"
        src, batch, dump = root/"base", root/"batch", root/"dump"

        def call(cmd, path):
            with path.open("rb") as data, dump.open("wb") as out:
                p = sp.run([exe, cmd], cwd=root, stdin=data, stdout=out, stderr=sp.PIPE, check=True)
            return list(map(json.loads, p.stderr.splitlines()))

        if replay:
            # Repeat one 10M-row series with the same positions and probes.
            n = SIZES[-1]
            base(src,n)
            call("load-split",src)
            final = []
            delta = dict(insert=BATCH,update=0,delete=-BATCH)[replay]
            summary = []
            for i, _, keys in continuous(n,replay,run):
                changed = payload(replay,keys)[1]
                final.extend(changed)
                batch.write_bytes(wire(changed))
                parts, m = call(replay,batch)
                if m["rows"] != n + (i+1)*delta:
                    raise ValueError(m)
                r, w = m["read_ns"], m["write_ns"]
                timing = [sum(parts[:2]), r, w, parts[2]-r-w, parts[3], sum(parts[4:])]
                if min(timing)<0 or sum(timing)!=sum(parts):
                    raise ValueError(timing)
                summary.append([i+1,m["read_bytes"],*[t/1e6 for t in [sum(parts),*timing]]])
                batch.write_bytes(wire((k,k.to_bytes(8,"big")) for k in sorted(keys)))
                call("select",batch)
                if dump.read_bytes() != wire([] if replay == "delete" else sorted(changed)):
                    raise ValueError("probe")
            call("scan",src)
            verify_all(src,dump,replay,final)
            if len(summary)!=SERIES:
                raise ValueError("missing replay")
            output = ROOT/"out"/f"replay-{replay}-{run}.csv"
            with output.open("w",newline="") as f:
                out = csv.writer(f,lineterminator="\n")
                out.writerow(["transaction","read_bytes","total_ms","setup_ms","read_ms",
                              "buffered_write_ms","remaining_encode_ms","flush_ms","commit_ms"])
                out.writerows(summary)
            print(output, "slowest",max(summary,key=lambda x:x[2]),flush=True)
            return

        for mode in modes:
            with (ROOT/"out"/("parts-"+mode+".csv")).open("w", newline="") as f:
                out = csv.writer(f,lineterminator="\n")
                out.writerow(["rows","op","rep","reads","read_bytes","growth","read_ns","write_ns",
                              *[k+"_ns" for k in PHASES]])
                for n in SIZES:
                    base(src,n)
                    for op in OPS:
                        call(mode,src)
                        samples = []
                        for rep, shape, keys in operations(n,op,1):
                            if shape != "spread":
                                continue
                            before = stored_bytes(root)
                            batch.write_bytes(wire(payload(op,keys)[1]))
                            parts, m = call(op,batch)
                            if m["rows"] != n+dict(insert=BATCH,update=0,delete=-BATCH)[op]:
                                raise ValueError(m)
                            out.writerow([n,op,rep,m["reads"],m["read_bytes"],m["bytes"]-before,
                                          m["read_ns"],m["write_ns"],*parts])
                            samples.append((sum(parts),m["read_ns"],m["write_ns"],sum(parts[4:]),
                                            parts[2]-m["read_ns"]-m["write_ns"]))
                            inverse, rows = payload(op,keys,True)
                            batch.write_bytes(wire(rows))
                            if call(inverse,batch)[-1]["rows"] != n:
                                raise ValueError("undo")
                        f.flush()
                        print(mode,n,op,"ms total,read,write,publish,other encode",
                              [round(statistics.median(col)/1e6,3) for col in zip(*samples)],flush=True)
                        call("scan",src)
                        identical(src,dump)
                        dump.unlink()
                        (root/"tree.nxb").unlink()
                        path, = root.glob("nodes.*")
                        path.unlink()


def report():
    writer = csv.writer(sys.stdout,lineterminator="\n")
    writer.writerow(["rows","op","layout","samples","total_ms","setup_ms","read_ms",
                     "buffered_write_ms","remaining_encode_ms","flush_ms","commit_ms",
                     "read_bytes","growth_bytes"])
    for mode in ("load","load-split"):
        with (ROOT/"out"/("parts-"+mode+".csv")).open() as f:
            records = list(csv.DictReader(f))
        labels = [(int(r["rows"]), r["op"], int(r["rep"])) for r in records]
        if labels != [(n,k,i) for n in SIZES for k in OPS for i in range(REPS)]:
            raise ValueError("incomplete diagnostic runs")
        for n in SIZES:
            for op in OPS:
                group = [r for r in records if int(r["rows"]) == n and r["op"] == op]
                samples = []
                for r in group:
                    t = [int(r[k+"_ns"]) for k in PHASES]
                    read, write = int(r["read_ns"]), int(r["write_ns"])
                    parts = [sum(t[:2]),read,write,t[2]-read-write,t[3],sum(t[4:])]
                    if min(parts) < 0 or sum(parts) != sum(t):
                        raise ValueError("timing boundaries")
                    samples.append([sum(t),*parts])
                writer.writerow([n,op,mode,len(group)] +
                                [statistics.median(xs)/1e6 for xs in zip(*samples)] +
                                [statistics.median(int(r[k]) for r in group)
                                 for k in ("read_bytes","growth")])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk",type=Path,nargs="?",help="build and run when specified, otherwise print CSV")
    parser.add_argument("modes",nargs="*")
    parser.add_argument("--replay",choices=OPS,help="time one continuous 10M series with the split layout")
    parser.add_argument("--run",type=int,choices=(1,2),default=1)
    args = parser.parse_args()
    if args.replay and (not args.sdk or args.modes):
        parser.error("--replay requires sdk and chooses load-split automatically")
    if any(x not in ("load","load-split") for x in args.modes):
        parser.error("use load or load-split")
    if args.sdk:
        profile(args.sdk,args.modes or ["load","load-split"],args.replay,args.run)
    else:
        report()
