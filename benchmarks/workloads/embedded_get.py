"""Attribute in-memory get latency using temporary copies of the macOS app."""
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

from benchmarks.workloads.embedded import ROOT, build, digest, measure, output, summarize

STEPS = ("list_init", "request", "dispatch", "footer", "copy_header_input",
         "walk_to_value", "copy_row", "walk_tail", "copy_end", "validate_finish",
         "result_header", "bytes_to_list", "release")
# Reference and diagnostics run the same workload. Change only how the error
# recovery point saves the signal mask in the three single-get intervals.
TRIALS = {"original": ("original", "save"), "saved": ("switch", "save"),
          "skip_bk_get": ("switch", "field"), "skip_all": ("switch", "all"),
          "trace_saved": ("trace", "save"), "trace_all": ("trace", "all")}


def edit(path, before, after):
    s = path.read_text()
    if s.count(before) != 1:
        raise ValueError(f"expected one match in {path}: {before}")
    path.write_text(s.replace(before, after))


def markers(src, host):
    db = src/"embedded/database.nx"
    tree = src/"engine/select/tree-reader.nx"
    io = src/"embedded/io.nx"
    with io.open("a") as f:
        f.write('extern "C" function get_mark(at: u64): void;\n')
    edit(db, "import { kv_invalid", "import { get_mark, kv_invalid")
    edit(tree, "import { RowPolicy }",
         "import { get_mark } from '../../embedded/io.nx';\nimport { RowPolicy }")
    edit(host, "start=clock_gettime", "get_mark(0); start=clock_gettime")
    edit(host, "samples[op][used[op]++]", "if (!op) get_mark(13);\n    samples[op][used[op]++]")
    edit(host, "if (point==17) {", "if (point==17) {\n        flush_marks();")
    edit(db, "let status = kv_result(u64(this.status(this.engine.serve(3))), u64(1));",
         "let codeRead = this.status(this.engine.serve(3));\n"
         "    get_mark(u64(9));\n    let status = kv_result(u64(codeRead), u64(1));")
    for file, at, target in [
            (db, 1, "this.stage(key, key);"), (db, 2, "let codeRead ="),
            (tree, 3, "if (this.footer() < 0)"),
            (tree, 4, "let width = 0;"),
            (tree, 5, "let found = this.walk("),
            (tree, 6, "bk_out(u64(s), u64(key - 2), u64(len + 6));"),
            (tree, 8, "if (found < 0)"),
            (db, 10, "kv_next();"), (db, 11, "for (let i = 0; i < n; i = i + 1) { result.add"),
            (db, 12, "kv_release();\n    }")]:
        edit(file, target, f"get_mark(u64({at})); {target}")
    line = "bk_out(u64(36), u64(0), u64(size));"
    edit(tree, line, line+" get_mark(u64(7));")
    inline = "bk_out(u64(s), u64(key - 2), u64(10 + len + value));"
    edit(tree, inline, "get_mark(u64(6)); "+inline+" get_mark(u64(7));")


def diagnostic(sdk, dest, trace):
    # Use the ordinary build script on a disposable copy. No probe code or
    # alternative error handling is compiled into the product.
    with TemporaryDirectory(dir=dest.parent) as tmp:
        root = Path(tmp)
        src = root/"src"
        for name in ("embedded", "engine", "platform"):
            shutil.copytree(ROOT/"src"/name, src/name)
        app = root/"app"
        shutil.copytree(ROOT/"benchmarks/embedded", app)
        script = root/"tools/build/embedded.py"
        script.parent.mkdir(parents=True)
        shutil.copyfile(ROOT/"tools/build/embedded.py", script)
        edit(script, "if (sigsetjmp(call.guard, 0))",
             ('calls++; {"fields++;" if name=="bk_get" else ""}\n    ' if trace else '') +
             'if (sigsetjmp(call.guard, {"save_field" if name=="bk_get" else "save_other"}))')
        edit(src/"embedded/engine.c", '#include "guards.h"',
             'extern int save_field,save_other;\nextern Word calls,fields;\n#include "guards.h"')
        host = app/"host.c"
        observe = (ROOT/"benchmarks/drivers/embedded_get.h").read_text()
        key = "enum { OPS=6, COUNT=528 };"
        edit(host, key, key+'\n#include <string.h>\n'+('#define GET_TRACE\n' if trace else '')+observe)
        edit(host, "void snapshot_usage(U point) {", "void snapshot_usage(U point) {\n    select_probe(point);")
        edit(host, "void start_sample(void) {", """void start_sample(void) {
    if (tracing_get) { save_field=mask_field; save_other=mask_other; }
""")
        edit(host, "if (op>=OPS", """if ((!op)!=tracing_get) abort();
    save_field=save_other=1;
    if (op>=OPS""")
        if trace:
            markers(src, host)
        sp.run([sys.executable, "-B", script, sdk, app, dest], check=True)


def read_trace(path):
    raw = [list(map(int, s.split())) for s in path.read_text().splitlines()]
    n = len(STEPS)
    assert len(raw) == 528*n
    assert all(len(row)==3 and row[1]>=row[2]>=0 for row in raw)
    return {k: raw[i::n] for i, k in enumerate(STEPS)}


def aggregate(runs):
    report = {}
    # Sum related intervals within each request before selecting a percentile.
    groups = {k: (k,) for k in STEPS}
    groups.update(setup=STEPS[:3], walk=("walk_to_value", "walk_tail"),
                  copy=("copy_header_input", "copy_row", "copy_end"),
                  result=STEPS[9:], total=STEPS)
    traces = [r["trace"] for r in runs if "trace" in r]
    # A different lookup path invalidates attribution of the paired timings.
    for trace in traces:
        for step in STEPS:
            assert [v[1:] for v in trace[step]] == [v[1:] for v in traces[0][step]]
    for trial in TRIALS:
        series = [r for r in runs if r["mode"] == trial]
        result = summarize(series)[trial]["us"]["get"]
        report[trial] = result
        if "trace" not in series[0]:
            continue
        stats = {}
        for name, group in groups.items():
            by_round = []
            for r in series:
                data = r["trace"]
                values = [[sum(data[k][i][col] for k in group) for col in range(3)]
                          for i in range(16, 528)]
                by_round.append([sorted(col)[255] for col in zip(*values)])
            ns, guards, gets = map(median, zip(*by_round))
            stats[name] = dict(us=ns/1000, guards=guards, bk_get=gets)
        result["phase_p50"] = stats
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rounds", type=int, default=12)
    args = parser.parse_args()
    if not __debug__ or args.rounds < 2 or args.rounds % 2:
        parser.error("enable assertions and choose an even number of rounds >= 2")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sources = [f for base in ("src", "benchmarks/embedded") for f in (ROOT/base).rglob("*") if f.is_file()]
    sources += [ROOT/f for f in ("tools/build/embedded.py", "benchmarks/workloads/embedded.py",
                                 "benchmarks/drivers/embedded_get.h", "benchmarks/workloads/embedded_get.py")]
    meta = dict(time=datetime.now().astimezone().isoformat(), os=platform.platform(),
                cpu=output("sysctl","-n","machdep.cpu.brand_string"), python=sys.version,
                cc=output("cc","--version").splitlines()[0], head=output("git","rev-parse","HEAD",cwd=ROOT),
                sdk=digest(args.sdk/"bin/naxus-compiler"), rounds=args.rounds, warmup=16, measured=512,
                source_sha256={str(f.relative_to(ROOT)): digest(f) for f in sources})
    with TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        build(args.sdk, ROOT/"benchmarks/embedded", work/"original")
        diagnostic(args.sdk, work/"switch", False)
        diagnostic(args.sdk, work/"trace", True)
        meta["binaries"] = {k: digest(work/k) for k in ("original", "switch", "trace")}
        (out/"environment.json").write_text(json.dumps(meta,indent=2)+"\n")
        runs = []
        for i in range(args.rounds):
            offset = (i//2) % len(TRIALS)
            order = list(TRIALS)
            order = order[offset:]+order[:offset]
            if i % 2:
                order.reverse()
            for pos, name in enumerate(order,1):
                binary, option = TRIALS[name]
                trace = work/"marks.txt"
                with TemporaryDirectory(dir=work) as root, patch.dict(
                        os.environ, KV_GET_PROBE=option, KV_GET_TRACE=str(trace)):
                    data = measure(work/binary, 2, Path(root), None)
                if binary == "trace":
                    data["trace"] = read_trace(trace)
                    trace.unlink()
                data.update(mode=name, round=i+1, order=pos)
                (out/f"{i+1:02}-{name}.json").write_text(json.dumps(data)+"\n")
                runs.append(data)
                print(i+1, name, "OK", flush=True)
        assert all(digest(ROOT/file)==sha for file,sha in meta["source_sha256"].items())
        (out/"summary.json").write_text(json.dumps(aggregate(runs),indent=2)+"\n")


if __name__ == "__main__":
    main()
