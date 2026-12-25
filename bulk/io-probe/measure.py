"""Driver and syscall intervals of the same C kernel driven by four languages."""
import csv
import os
from pathlib import Path
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent
BINS = ("c","naxus","rust","go","c-debug","naxus-debug")


def trial(exe,n,split,reserve,work):
    with TemporaryDirectory(dir=work) as d:
        env = dict(os.environ,NBYTES=str(n),SPLIT=str(split),RESERVE=str(reserve))
        raw = sp.check_output([ROOT/"out"/exe],cwd=d,env=env,timeout=180,text=True)
        rows = [list(map(int,line.split(","))) for line in raw.splitlines()]
        assert [r[0] for r in rows]==list(range(160)),(exe,n,split,reserve,len(rows))
        data = (Path(d)/"trial").read_bytes()
        assert len(data)==10*n
        if n:
            body = bytes((i*17+53)%256 for i in range(1,257))
            body = (body*(n//256+1))[:n-1]
            for i in range(10):
                assert data[i*n:(i+1)*n]==bytes([150+i])+body
        return rows


if __name__=="__main__":
    label,work = sys.argv[1:]
    out = csv.writer(sys.stdout,lineterminator="\n")
    out.writerow(("system","driver","bytes","split","reserve","run","seq","reset_ns",
                  "write_ns","sync_ns","total_ns"))
    cases = [(0,0,0)]+[(n,s,r) for n in (18069,530069) for s,r in ((1,0),(0,0),(0,1))]
    for run in (1,2):
        for n,s,r in cases[::1 if run==1 else -1]:
            for exe in BINS[::1 if run==1 else -1]:
                try:
                    group = trial(exe,n,s,r,work)
                except sp.CalledProcessError as e:
                    if e.returncode==77 and r:
                        print(label,exe,"KEEP_SIZE unavailable",file=sys.stderr)
                        continue
                    raise
                for row in group:
                    out.writerow([label,exe,n,s,r,run,*row])
