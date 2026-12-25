"""Force many overlapping generations with a deliberately small page budget."""
import csv
from pathlib import Path
import random
import sys
from tempfile import TemporaryDirectory

from check import ROOT, eq
from check_snapshots import test_binary
from check_wal import client, fixture
from public_probe import LAYOUTS

N = 100000
FRAMES = 96
ROUNDS = 1200


def stress(exe, path, name):
    fixture(exe,path,N,name=="column")
    rng = random.Random(29152)
    public = set(range(1000,N+1,1000))
    state = {}
    times = []
    with client(exe,path,FRAMES) as c:
        for trial in range(ROUNDS):
            # Keep the same eight hot IDs, spread 24 others over the table.
            ids = [1,2,3,1000,1024,1025,99999,N] + rng.sample(range(2000,99000),24)
            changes = []
            for i in sorted(ids):
                flag, score = rng.randrange(2),rng.randrange(97)
                changes.append((i,flag,score))
                state[i] = (flag,score)
                if flag:
                    public.add(i)
                else:
                    public.discard(i)
            elapsed = c.edit(changes)
            times.append(elapsed)
            if trial % 50 == 49:
                eq(c.call(2)[1],[sum(state.get(i,(1,i%97))[1] for i in public)])
        c.call(18)
        stats = c.stats()
        info = c.details()
        eq(stats["seq"],ROUNDS)
        if stats["peak"] > FRAMES or stats["checkpoints"] < 100:
            raise ValueError(stats)
        c.verify(state,public,N)
    with client(exe,path,FRAMES) as c:
        eq(c.initial["seq"],ROUNDS)
        eq(c.initial["replayed"]*416,stats["wal_bytes"])
        c.verify(state,public,N)
        c.call(3)
        c.call(6)
    with client(exe,path,FRAMES) as c:
        eq(c.initial["replayed"],0)
        c.verify(state,public,N)
    latencies = sorted(times)
    return dict(engine=name,rows=N,transactions=ROUNDS,frames=FRAMES,peak=stats["peak"],
                checkpoints=stats["checkpoints"],pressure=info["pressure"],
                tail_bytes=info["tail_bytes"],data_pages=info["data_pages"],
                index_pages=info["index_pages"],after_cut=stats["wal_bytes"]//416,
                p99_ms=latencies[ROUNDS*99//100-1]/1e6,max_ms=latencies[-1]/1e6)


if __name__=="__main__":
    with test_binary(Path(sys.argv[1]),False) as build, TemporaryDirectory(dir="/private/tmp") as d:
        results = [stress(build/"release/table-probe",Path(d)/name,name) for name in LAYOUTS]
    (ROOT/"out").mkdir(exist_ok=True)
    with (ROOT/"out/background-pressure.csv").open("w") as f:
        writer = csv.DictWriter(f,results[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    print(results)
