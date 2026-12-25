"""Reproduce distributed inserts with controlled placement, delay and I/O."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event
import time
from types import SimpleNamespace

from tools.build.build import build, ROOT
from benchmarks.workloads.compare_edits import (BATCH, EXE, SERIES, SIZES, base, continuous, native,
                           payload, verify_all, verify_keys, wire)

CASES = ("reuse", "append_wait", "reuse_wait", "append", "reuse_busy")
PHASES = ("open", "free_map", "input", "resume", "dir_sync", "payload", "payload_io",
          "node_read", "index_io", "index_other", "flush", "data_sync", "data_close",
          "free_merge", "free_write", "head_sync", "head_other", "dir_before", "rename",
          "dir_after", "finish")
MIB = 1024*1024


def compete(fd, block, offset, started):
    # One bounded 32 MiB write per transaction on a different temporary file.
    begin = time.monotonic_ns()
    started.set()
    if os.pwrite(fd,block,offset) != len(block):
        raise IOError("short competing write")
    os.fsync(fd)
    return begin, time.monotonic_ns()


def measure_one(exe, d, batch, disk, env, i, op="insert", writer=None, pool=None, block=None):
    with batch.open("rb") as f:
        before = disk.sample()
        if block:
            started = Event()
            job = pool.submit(compete, writer.fileno(), block, (i%8)*len(block), started)
            if not started.wait(timeout=10):
                raise TimeoutError("competing writer did not start")
        begin = time.monotonic_ns()
        p = sp.run([exe,op], cwd=d, stdin=f, stdout=sp.DEVNULL, stderr=sp.PIPE,
                   env=env, timeout=60)
        end = time.monotonic_ns()
        counters = disk.delta(before)
        overlap = 0
        if block:
            a,b = job.result(timeout=60)
            overlap = max(0,min(end,b)-max(begin,a))
    if p.returncode:
        raise RuntimeError(p.returncode,p.stderr[:300])
    trace, m = map(json.loads,p.stderr.splitlines())
    if not 0 < m["ns"] <= end-begin or sum(trace[k] for k in PHASES) != m["ns"]:
        raise ValueError(("phase clocks",trace,m))
    if sum(trace[k] for k in PHASES[10:-1]) != sum(m["commit_ns"]):
        raise ValueError("commit phases")
    if trace["data_sync"] + trace["data_close"] != m["commit_ns"][1]:
        raise ValueError("data sync clock")
    if not 0 < trace["cpu"] or m["pinned"]:
        raise ValueError(("unexpected CPU time or reader", trace, m))
    return dict(m, seq=i+1, trace=trace, disk=counters, wall_ns=end-begin, overlap_ns=overlap)


def trial(exe, src, d, n, run, case, disk, wait):
    env = os.environ.copy()
    env.pop("NX_LATENCY_APPEND",None)
    if case.startswith("append"):
        env["NX_LATENCY_APPEND"] = "1"
    batch, output = d/"batch", d/"result"
    samples, changed = [], []
    db = SimpleNamespace(root=d)
    block = os.urandom(32*MIB) if case=="reuse_busy" else None
    pause = wait if "_" in case else 0
    with TemporaryFile(dir=d) as writer, ThreadPoolExecutor(max_workers=1) as pool:
        initial = native(d, "load-reuse", src, output)
        loaded = time.monotonic_ns()
        output.unlink()
        before = disk.sample()
        if pause:
            time.sleep(pause)
        idle = disk.delta(before)
        previous, free = initial["bytes"], 0
        for i, _, keys in continuous(n,"insert",run):
            rows = payload("insert",keys)[1]
            batch.write_bytes(wire(rows))
            if not i:
                gap = time.monotonic_ns()-loaded
            m = measure_one(exe,d,batch,disk,env,i,writer=writer,pool=pool,block=block)
            free += m["retired"] + m["slack"] - m["reused"]
            growth = m["bytes"]-previous
            if m["rows"] != n+BATCH*(i+1) or free != m["free_bytes"]:
                raise ValueError(m)
            prev_head = samples[-1]["head_bytes"] if samples else initial["head_bytes"]
            if growth != m["added"] + m["head_bytes"] - prev_head:
                raise ValueError("incorrect length")
            if case.startswith("append") and m["reused"]:
                raise ValueError("unexpected allocation from the free list")
            previous = m["bytes"]
            samples.append(m)
            verify_keys(db,False,output,keys,rows)
            changed.extend(rows)
    scan = native(d,"scan",src,output)
    verify_all(src,output,"insert",changed)
    if scan["rows"] != n+SERIES*BATCH or len(samples) != SERIES:
        raise ValueError("short replay")
    if case.startswith("reuse") and not any(s["reused"] for s in samples):
        raise ValueError("no reuse")
    return dict(n=n, engine="nx", run=run, case=case, loaded=initial, gap_ns=gap,
                idle=idle, samples=samples, verified=scan["rows"])


def build_probe(sdk, root):
    shutil.copyfile(ROOT/"naxus.toml", root/"naxus.toml")
    shutil.copytree(ROOT/"src", root/"src")
    build(sdk,project=root,latency=True)
    return root/"out/release/kv-bulk"


def measure(sdk, smoke):
    from tools.profiling.disk_counters import Disk
    if not EXE.is_file():
        raise RuntimeError("first run python3 -B -m tools.build.build .work/sdk")
    disk = Disk()
    n = SIZES[0] if smoke else SIZES[-1]
    name = "latency-nx" + ("-smoke" if smoke else "") + ".jsonl"
    wait = 0.1 if smoke else 10
    try:
        with TemporaryDirectory(prefix="nxwait-", dir="/private/tmp") as tmp:
            root = Path(tmp)
            exe = build_probe(sdk,root)
            src = root/"base"
            base(src,n)
            with (ROOT/"out"/name).open("w") as out:
                print(json.dumps(dict(wait=wait,n=n,cases=CASES)),file=out,flush=True)
                for run in ((1,) if smoke else (1,2)):
                    for case in (CASES if run==1 else CASES[::-1]):
                        with TemporaryDirectory(dir=root) as path:
                            r = trial(exe,src,Path(path),n,run,case,disk,wait)
                            print(json.dumps(r),file=out,flush=True)
                            t = [s["ns"] for s in r["samples"]]
                            print(run,case,r["verified"],"median/max ms",median(t)/1e6,
                                  max(t)/1e6,flush=True)
    finally:
        disk.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("--smoke",action="store_true")
    args = parser.parse_args()
    measure(args.sdk,args.smoke)
