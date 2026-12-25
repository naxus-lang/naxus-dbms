"""Log disk0 counters with monotonic timestamps through the final burst run."""
import argparse
import csv
import os
from pathlib import Path
import pty
import subprocess as sp
from time import monotonic_ns


def sample(root):
    last = root/"baseline-burst-10000000-2.json"
    if last.exists():
        raise ValueError("use a new control directory")
    master,slave = pty.openpty()
    cmd = ["/usr/sbin/iostat","-I","-d","-w","1","disk0"]
    with sp.Popen(cmd,stdout=slave) as p, os.fdopen(master) as source, (root/"disk.csv").open("x") as sink:
        os.close(slave)
        try:
            writer = csv.writer(sink,lineterminator="\n")
            writer.writerow(("start","end","transfers","mb"))
            t = 0
            for line in source:
                fields = line.split()
                if len(fields)!=3 or not fields[1].isdigit():
                    continue
                now = monotonic_ns()
                # The first line covers the interval since boot.
                if t:
                    writer.writerow((t,now,int(fields[1]),float(fields[2])))
                    sink.flush()
                t = now
                if last.exists():
                    break
        finally:
            p.terminate()


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root",type=Path)
    sample(parser.parse_args().root)
