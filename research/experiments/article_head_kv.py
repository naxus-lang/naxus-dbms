"""Compare the wal-elastic path in two saved article session builds."""
import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import platform
import shutil
from statistics import median
import struct
from unittest.mock import patch

from research.experiments.article_head_bench import OUT, require, write
from benchmarks.workloads.compare_tree_wal import client, verify_stream
from benchmarks.workloads import managed_native
from benchmarks.workloads.managed_probe import workload
from benchmarks.workloads.platform_probe import audit, fingerprint, OPS
from tools.reporting.report_tree_wal import stats


@contextmanager
def session_client(root,output,cmd,exe,env):
    # Both benchmark binaries send a 16-byte greeting before the KV frames.
    with client(root,output,cmd,exe,env) as c:
        with output.open("rb") as f:
            require(f.read(16)==struct.pack(">QQ",c.initial["token"],c.initial["seq"]),"hello")
        yield c


def verify_session(src,output,edits):
    stripped = output.with_suffix(".scan")
    with output.open("rb") as f, stripped.open("wb") as g:
        f.seek(16)
        shutil.copyfileobj(f,g)
    verify_stream(src,stripped,edits)


def run(previous):
    variants = {"before":previous,"current":OUT/"base"}
    require(not previous.samefile(variants["current"]),"supply the earlier base session")
    rows = []
    for r in range(8):
        seed = r//4+1
        digest = fingerprint(100000,seed)
        for name in list(variants)[::1 if r%2==0 else -1]:
            d = managed_native.native_trial(100000,seed,"elastic",workload,
                                             service="wal-elastic",binary=variants[name])
            d.update(engine="elastic",system=platform.system(),machine=platform.machine(),
                     run=seed,rows=100000,digest=digest)
            audit(d)
            (OUT/f"kv-{name}-{r}.json").write_text(json.dumps(d))
            rows.extend(dict(pair=r+1,version=name,**x) for x in d["samples"])
    summarize(rows,variants)


def summarize(rows,variants):
    out = []
    for pair in range(9):
        for op in OPS:
            for k in variants:
                s = [x for x in rows if x["version"]==k and x["op"]==op and (not pair or x["pair"]==pair)]
                require(len(s)==(50 if pair else 400),"sample count")
                out.append(dict(pair=pair or "all",op=op,version=k,**stats(x["ns"] for x in s),
                                cpu_median_ms=median(x["cpu_ns"] for x in s)/1e6,
                                sync_median_ms=median(x["sync_ns"] for x in s)/1e6))
    write(OUT/"kv.csv",out)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("previous",type=Path,help="saved pre-change article_commit_probe base")
    args = parser.parse_args()
    with patch.object(managed_native,"client",session_client), patch.object(managed_native,"verify_stream",verify_session):
        run(args.previous.resolve())
