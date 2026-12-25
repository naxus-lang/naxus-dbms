"""Isolate same-file fsync contention on scratch files, without a DB process."""
import argparse
import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Thread
from time import monotonic_ns, sleep


def run(paths,files,block,turn,phase):
    side = turn%2
    fd = files[side].fileno()
    # Keep byte 0 unchanged. Both readers use separate open()s and the
    # same flags, offset and length; only one names the synced file.
    os.ftruncate(fd,4096)
    def extend():
        for j in range(48):
            if os.pwrite(fd,block,4096+j*len(block))!=len(block):
                raise IOError("short write")
    if phase!="extend":
        extend()
    barrier = Barrier(3,timeout=5)
    done = Event()
    traces = {"same":[],"other":[]}
    def read(name,index):
        with paths[index].open("rb") as f:
            probe = f.fileno()
            expected = bytes(4096)
            if os.pread(probe,4096,0)!=expected:
                raise IOError("initial contents")
            barrier.wait()
            while not done.is_set():
                start = monotonic_ns()
                data = os.pread(probe,4096,0)
                stop = monotonic_ns()
                traces[name].append((start,stop,data==expected))
                sleep(.00025)
    readers = [Thread(target=read,args=("same",side)),Thread(target=read,args=("other",1-side))]
    for t in readers:
        t.start()
    try:
        barrier.wait()
        sleep(.002)
        start = monotonic_ns()
        if phase=="extend":
            extend()
        elif phase=="sync":
            os.fsync(fd)
        else:
            sleep(.012)
        stop = monotonic_ns()
    finally:
        done.set()
        for t in readers:
            t.join()
    if phase!="sync":
        os.fsync(fd)
    row = dict(turn=turn+1,file=side,phase=phase,window_ms=(stop-start)/1e6)
    for name,samples in traces.items():
        if not samples or not all(ok for _,_,ok in samples):
            raise IOError("probe failed")
        hits = [(a,b) for a,b,_ in samples if a<stop and b>start]
        row[name+"_reads"] = len(hits)
        row[name+"_max_ms"] = max((b-a for a,b in hits),default=0)/1e6
        row[name+"_overlap_ms"] = max((min(b,stop)-max(a,start) for a,b in hits),default=0)/1e6
    return row


def study(d):
    paths = [d/"a",d/"b"]
    block = os.urandom(512*1024)
    results = []
    with paths[0].open("xb") as a, paths[1].open("xb") as b:
        for f in (a,b):
            f.truncate(4096+24*len(block))
            os.fsync(f.fileno())
        for turn in range(24):
            phases = ["extend","sync","idle"]
            i = turn%3
            for phase in phases[i:]+phases[:i]:
                results.append(run(paths,(a,b),block,turn,phase))
    return results


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("dest",type=Path)
    args = p.parse_args()
    with TemporaryDirectory() as tmp:
        samples = study(Path(tmp))
    with args.dest.open("w",newline="") as f:
        writer = csv.DictWriter(f,samples[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(samples)
    for phase in ("idle","extend","sync"):
        rows = [x for x in samples if x["phase"]==phase]
        print("phase",phase,"max ms",*[max(x[k] for x in rows)
              for k in ("window_ms","same_max_ms","other_max_ms")])
