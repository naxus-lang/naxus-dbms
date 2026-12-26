"""Attribute synchronous embedded KV commits on macOS. Only staged sources receive timing hooks."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import platform
import shutil
from statistics import median
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

from benchmarks.workloads.embedded import OPS, ROOT, build, digest, measure, output, summarize

STEPS = ("preview", "prepare", "wal_write", "wal_sync", "seal", "data_write", "data_sync",
         "head_prepare", "head_create", "head_inspect", "head_xattr", "head_write",
         "head_sync", "head_close", "rename", "dir_sync", "truncate", "reset_sync", "cleanup")
COUNTS = ("syncs", "wal_bytes", "data_bytes", "head_bytes", "spans")
PHASES = dict(prepare=STEPS[:2], wal=STEPS[2:4], data=STEPS[4:7], publish=STEPS[7:16],
              reclaim=STEPS[16:18], cleanup=STEPS[18:])
SYNCS = tuple(k for k in STEPS if k.endswith("_sync"))


def edit(file, old, new):
    text = file.read_text()
    if text.count(old) != 1:
        raise ValueError(f"expected one match for {old} in {file}")
    file.write_text(text.replace(old, new))


def traced_build(sdk, dest):
    with TemporaryDirectory(dir=dest.parent) as tmp:
        root = Path(tmp)
        src = root/"src"
        for name in ("embedded", "engine", "platform"):
            shutil.copytree(ROOT/"src"/name, src/name)
        script = root/"tools/build/embedded.py"
        script.parent.mkdir(parents=True)
        shutil.copyfile(ROOT/"tools/build/embedded.py", script)
        app = root/"app"
        shutil.copytree(ROOT/"benchmarks/embedded", app)
        host = app/"host.c"
        hook = (ROOT/"benchmarks/drivers/embedded_write.h").read_text()
        edit(host, "U storage_mode(void)", hook+"\nU storage_mode(void)")
        edit(host, "start=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);", "start=begin_trace();")
        line = "samples[op][used[op]++]=elapsed;"
        edit(host, line, "finish_trace(op,start+elapsed);\n    "+line)
        edit(host, "if (point==17) {", "if (point==17) {\n        flush_trace();")

        edit(src/"embedded/engine.c", '#include "scope.h"', '''void write_mark(int);
void count_sync(void);
#include "scope.h"
void write_sizes(Word,Word,Word,Word);''')
        trans = src/"engine/transaction"
        wal = src/"engine/wal/tree-wal.h"
        io = src/"platform/common/io.c"
        line = "static int syncfd(int fd) {"
        edit(trans/"sync-order.h", line, line+"\n    count_sync();")
        line = "U kv_commit(U id) {"
        edit(src/"embedded/transaction.h", line, line+"\n    write_mark(0);")
        edit(io, "if (HEAD_SYNC(h) || close(h)) return 7;",
             "write_mark(11); if (HEAD_SYNC(h)) return 7; write_mark(12); if (close(h)) return 7;")
        slots = trans/"kv-head.h"
        edit(slots, "    U stride=KV_PAGE;",
             "    write_sizes(0,0,HEAD+bytes+2*PAIR_TAG,0); U stride=KV_PAGE;")
        line = "    int h=call.maintaining ? resident_head() : open_kv_head();"
        edit(slots, line, "    write_sizes(0,0,PAIR_TAG,0); write_mark(7);" + line + " write_mark(9);")
        edit(slots, "    if (HEAD_SYNC(h)) return 7;",
             "    write_mark(11); if (HEAD_SYNC(h)) return 7; write_mark(12);")
        edit(slots, "    kv_head.side=side;", "    write_mark(13); kv_head.side=side;")
        cut = src/"embedded/checkpoint.h"
        edit(cut, "if (ftruncate(g->fd,0) || syncfd(g->fd) || fstat(g->fd,&r->log[i])) fail(7);",
             "if (ftruncate(g->fd,0)) fail(7); write_mark(16); if (syncfd(g->fd)) fail(7); "
             "write_mark(17); if (fstat(g->fd,&r->log[i])) fail(7);")
        edit(cut, "write_at(store,g->bytes", "write_sizes(0,part,0,1); write_at(store,g->bytes")
        edit(cut, "if (publish(g->limit", "write_sizes(0,0,g->manifest_bytes,0); if (publish(g->limit")
        edit(cut, "    call.maintaining=1;", "    write_mark(1); call.maintaining=1;")
        edit(wal, "active->log_bytes += RECORD+length;",
             "active->log_bytes += RECORD+length; write_sizes(RECORD+length,0,0,0);")
        # Each hook closes the named interval. All writes, syncs, error
        # outcomes, the rename, truncation and their order stay intact.
        for file, index, target in [
            (trans/"group.h", 1, "log_edit(group_crc);"),
            (wal, 2, "if (syncfd(active->fd)) exit(8);"),
            (wal, 3, "times.sync = wal_clock()-written;"),
            (cut, 4, 'KV_STOP("kv-frozen");'),
            (cut, 5, 'KV_STOP("kv-slice");'),
            (cut, 6, 'KV_STOP("wal-data");'),
            (io, 7, "int h = mkstemp(temp);"),
            (src/"embedded/scope.h", 8, "if (fstat(call.root,&st) || !claim("),
            (src/"embedded/recovery.h", 9, "return !fsetxattr(fd,tag,"),
            (io, 10, "if (h < 0) return 7;\n    pending = 1;"),
            (io, 13, 'if (rename(temp,"tree.nxb"))'),
            (io, 14, "if (syncfd(dir)) return 8;"),
            (io, 15, "done_at = nanos();"),
        ]:
            edit(file, target, f"write_mark({index}); "+target)
        sp.run([sys.executable, "-B", script, sdk, app, dest], check=True)


def read_trace(path, run):
    result = {op: [] for op in OPS[2:]}
    for line in path.read_text().splitlines():
        op, i, *values = map(int, line.split())
        rows = result[OPS[op]]
        assert len(rows) == i and values[0] >= 1 and min(values) >= 0
        row = dict(zip(COUNTS+STEPS, values, strict=True))
        assert row["syncs"] == 1 + sum(row[k] > 0 for k in SYNCS if k != "wal_sync")
        assert sum(row[k] for k in STEPS) == run["ns"][OPS[op]][i]
        rows.append(row)
    assert all(len(rows)==528 for rows in result.values())
    return result


def attribute(runs, op):
    # Aggregate within the request first. Quantiles of individual components
    # need not add up to the end-to-end quantile.
    groups = {k: (k,) for k in STEPS}
    groups.update({"phase_"+k:v for k,v in PHASES.items()})
    groups.update(total=STEPS, all_syncs=SYNCS, publish_nonsync=tuple(
        k for k in PHASES["publish"] if k not in SYNCS))
    phases = {k: [] for k in groups}
    counts = {k: [] for k in COUNTS}
    slow, rest = [], []
    for run in runs:
        rows = run["trace"][op][16:]
        for k in counts:
            counts[k].extend(row[k] for row in rows)
        samples = [{k:sum(row[t] for t in items) for k,items in groups.items()} for row in rows]
        samples.sort(key=lambda s:s["total"])
        for k in groups:
            phases[k].append(sorted(s[k] for s in samples)[255])
        # Nearest-rank p99 is the 507th of 512. Select by total latency.
        slow.extend(samples[506:])
        rest.extend(samples[:506])
    p50 = {k:median(v)/1000 for k,v in phases.items()}
    def mean_us(series, key):
        return sum(s[key] for s in series)/len(series)/1000
    ordinary = {k:mean_us(rest,k) for k in groups}
    tail = {k:mean_us(slow,k) for k in groups}
    extra = {k:tail[k]-ordinary[k] for k in groups}
    # Also count which step grew most often. A single stall can skew the means.
    typical = {k:median(s[k] for s in rest) for k in STEPS}
    worst = [max(STEPS, key=lambda k:s[k]-typical[k]) for s in slow]
    return dict(p50_us=p50, slow_count=len(slow), slow_mean_us=tail, other_mean_us=ordinary,
                excess_us=extra, largest_excess_count={k:worst.count(k) for k in STEPS},
                counts={k:[min(v),median(v),max(v)] for k,v in counts.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--baseline", type=Path, help="trusted earlier build of benchmarks/embedded")
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    if not __debug__ or args.rounds < 2 or args.rounds % 2:
        parser.error("enable assertions and select an even number of rounds >= 2")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sources = [p for key in ("src", "benchmarks/embedded") for p in (ROOT/key).rglob("*") if p.is_file()]
    sources += [ROOT/key for key in ("tools/build/embedded.py", "benchmarks/workloads/embedded.py",
                "benchmarks/workloads/embedded_write.py", "benchmarks/drivers/embedded_write.h",
                "benchmarks/drivers/embedded_pg.c")]
    meta = dict(time=datetime.now().astimezone().isoformat(), os=platform.platform(),
                cpu=output("sysctl","-n","machdep.cpu.brand_string"), python=sys.version,
                cc=output("cc","--version").splitlines()[0], head=output("git","rev-parse","HEAD",cwd=ROOT),
                sdk=digest(args.sdk/"bin/naxus-compiler"), rounds=args.rounds, warmup=16, measured=512,
                source_sha256={str(f.relative_to(ROOT)): digest(f) for f in sources})
    with TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        binaries = {"original":work/"original", "trace":work/"trace"}
        build(args.sdk, ROOT/"benchmarks/embedded", binaries["original"])
        traced_build(args.sdk, binaries["trace"])
        if args.baseline:
            binaries["baseline"] = args.baseline.resolve(strict=True)
        bindir = None
        if args.postgres:
            bindir = Path(output("pg_config","--bindir"))
            meta["postgres"] = output(bindir/"postgres","--version")
            binaries["postgres"] = work/"pg"
            sp.run(["cc","-O2","-Wall","-Wextra","-Werror", "-I"+output("pg_config","--includedir"),
                    ROOT/"benchmarks/drivers/embedded_pg.c", ROOT/"benchmarks/embedded/host.c",
                    "-L"+output("pg_config","--libdir"), "-lpq","-o",work/"pg"], check=True)
        meta["binaries"] = {k:digest(v) for k,v in binaries.items()}
        (out/"environment.json").write_text(json.dumps(meta,indent=2)+"\n")
        runs = []
        for i in range(args.rounds):
            offset = (i//2)%len(binaries)
            order = list(binaries)
            order = order[offset:]+order[:offset]
            if i%2:
                order.reverse()
            for pos, name in enumerate(order,1):
                with TemporaryDirectory(dir=work) as root:
                    if name=="trace":
                        path = work/"trace.txt"
                        with patch.dict(os.environ, KV_WRITE_TRACE=str(path)):
                            data = measure(binaries[name], 0, Path(root), None)
                        data["trace"] = read_trace(path, data)
                        path.unlink()
                    else:
                        data = measure(binaries[name], 3 if name=="postgres" else 0, Path(root), bindir)
                data.update(mode=name, round=i+1, order=pos)
                (out/f"{i+1:02}-{name}.json").write_text(json.dumps(data)+"\n")
                runs.append(data)
                print(i+1, name, "OK", flush=True)
        assert all(digest(ROOT/file)==sha for file,sha in meta["source_sha256"].items())
        summary = summarize(runs)
        traced = [r for r in runs if r["mode"]=="trace"]
        summary["trace"]["breakdown"] = {op:attribute(traced,op) for op in OPS[2:]}
        (out/"summary.json").write_text(json.dumps(summary,indent=2)+"\n")


if __name__ == "__main__":
    main()
