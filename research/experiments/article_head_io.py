"""Diagnostic control: same independent writes immediately before vs during updates."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import permutations
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event
from time import sleep

from research.experiments.article_head_bench import (OUT, Native, Profile, canonical, clone_table, fixture,
                                load_native, require, verify_heads, write)
from benchmarks.workloads.article_index_bench import measure
from research.experiments.article_sync_probe import audit
from tools.reporting.report_article_head import IDX, pct99

N = 100000
ARMS = ("base","previous","paired")
CASES = ("idle","prior","during")


def external(fd,payload,ready):
    for j in range(4):
        ready.set()
        size = len(payload)
        require(os.pwrite(fd,payload,j*size)==size,"short external write")
        os.fsync(fd)
        if j<3:
            sleep(.035)


def run(tmp):
    seed = tmp/"seed"
    seed.mkdir()
    load_native(Native(seed),N,paired=True)
    roots,connections = {},{}
    samples = {(case,arm):[] for case in CASES for arm in ARMS}
    payload = os.urandom(8*1024*1024)
    with ExitStack() as stack:
        for case in CASES:
            for arm in ARMS:
                key = case,arm
                root = roots[key] = tmp/(case+"-"+arm)
                clone_table(seed,root)
                if arm!="paired":
                    head = root/"tree.nxb"
                    fixture(head,canonical(head.read_bytes()))
                c = connections[key] = Profile(root,OUT/("profile-previous" if arm=="previous" else "profile-base"))
                stack.callback(c.kill)
        file = stack.enter_context((tmp/"external").open("w+b"))
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        orders = list(permutations(CASES))
        for b in range(-1,18):
            start = (b+1)*100
            answers = signatures = None
            for case in orders[b%len(orders)]:
                for arm in ARMS:
                    c = connections[case,arm]
                    c.updates,c.signatures = [],[]
                job = None
                if b>=0 and case!="idle":
                    ready = Event()
                    job = pool.submit(external,file.fileno(),payload,ready)
                    require(ready.wait(timeout=5),"external startup")
                    if case=="prior":
                        job.result()
                replies = {arm:[] for arm in ARMS}
                for j in range(start,start+100):
                    k = j%len(ARMS)
                    for arm in ARMS[k:]+ARMS[:k]:
                        c = connections[case,arm]
                        _,reply = measure(c,N,j,1,0)
                        replies[arm].extend(reply)
                if job:
                    job.result()
                for arm in ARMS:
                    c = connections[case,arm]
                    if answers is None:
                        answers,signatures = replies[arm],c.signatures
                    require(answers==replies[arm] and signatures==c.signatures,"different requests")
                    if b>=0:
                        samples[case,arm].extend(c.updates)
    verify_heads(roots.values())
    for root in roots.values():
        audit(root,N,1900)
    rows = []
    for (case,arm),series in samples.items():
        require(len(series)==1800,"missing rows")
        sync = [sum(x[1][i] for i in IDX) for x in series]
        tail = sorted(series)[-18:]
        rows.append(dict(rows=N,arm=arm,background=case,count=len(series),
                    median_us=median(x[0] for x in series)/1000,p99_us=pct99([x[0] for x in series])/1000,
                    sync_p99_us=pct99(sync)/1000,sync_ge_1ms=sum(s>=1e6 for s in sync),
                    sync_ge_7ms=sum(s>=7e6 for s in sync),
                    sync_cpu_p99_us=pct99([sum(x[2]) for x in series])/1000,
                    tail_sync_majority=sum(sum(x[1][i] for i in IDX)*2>x[0] for x in tail)))
    write(OUT/"io.csv",rows)


if __name__=="__main__":
    with TemporaryDirectory() as folder:
        run(Path(folder))
    print("independent I/O controls and restart OK")
