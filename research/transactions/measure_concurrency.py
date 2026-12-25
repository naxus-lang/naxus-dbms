"""M29.4. Validate the full committed history, reader observations and retries."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from math import ceil
from pathlib import Path
import subprocess as sp
from tempfile import TemporaryDirectory
from threading import Barrier, Event
from time import perf_counter_ns, sleep

from check_tx import ROOT, pack, require, success, verify

EXE = ROOT/"out/release/kv-tx"
OUT = ROOT/"out/concurrency-load.json"
KEYS = (b"a", b"c", b"e", b"z")
N = 128
READERS = 2
CASES = [(op, writers, split) for writers, split in ((1, False), (4, False), (4, True))
         for op in ("apply", "commit", "replace-if")]


def value(n):
    return n.to_bytes(8, "big")+bytes(2992)


def contents(counts):
    return {k: value(n) for k, n in zip(KEYS, counts)}


def observe(d, name):
    out = d.parent/name
    p = sp.run([EXE, "view", "scan", out], cwd=d, capture_output=True, check=True, timeout=15)
    data = out.read_bytes()
    out.unlink()
    # Every field, row order and byte is checked, not just the sum.
    counts = [int.from_bytes(data[30+i*3011:38+i*3011], "big") for i in range(len(KEYS))]
    require(data == pack(contents(counts).items()), "invalid observation")
    return int(p.stdout), counts


def replay(row):
    history = {1: [0]*len(KEYS)}
    current = 1
    commits = sorted((w for worker in row["writers"] for w in worker), key=lambda w: w["gen"])
    require(len(commits) == N, "ack count")
    for w in commits:
        require(w["gen"] > current and history.get(w["from"]) == w["seen"], ("broken chain", w))
        if row["mode"] == "replace-if":
            require(history[current][w["key"]] == w["seen"][w["key"]], ("stale value", w))
        else:
            require(w["from"] == current, ("stale generation", w))
        state = history[current].copy()
        state[w["key"]] += 1
        require(w["value"] == state[w["key"]], ("lost increment", w))
        current = w["gen"]
        history[current] = state
    readers = row["readers"]
    require(len(readers) == READERS and all(readers), "missing observer")
    for observations in readers:
        previous = 1
        for gen, values in observations:
            require(gen >= previous and history.get(gen) == values, (previous, gen, values))
            previous = gen
    for worker in row["writers"]:
        previous = 1
        for w in worker:
            require(len(w["rejected"]) == w["busy"]+w["stale"], "retry counts")
            for gen, observed in w["rejected"]:
                require(gen >= previous and history.get(gen) == observed, ("retry read", gen))
                previous = gen
            require(w["from"] >= previous, "writer went backwards")
            previous = w["gen"]
    target = [N//len(KEYS)]*len(KEYS) if row["split"] else [N, 0, 0, 0]
    require(history[current] == target, "final counts")
    return current, contents(target)


def run(op, writers, split):
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        d = base/"db"
        d.mkdir()
        (base/"initial").write_bytes(pack(contents([0]*4).items()))
        for i, k in enumerate(KEYS):
            (base/f"k{i}").write_bytes(k)
        success(EXE, d, ["init", "4096", "../initial"], 1)
        start = Barrier(READERS+writers+1, timeout=15)
        done = Event()

        def reader(worker):
            start.wait()
            reads = []
            while not done.is_set() or not reads:
                reads.append(observe(d, f"r{worker}"))
            return reads

        def writer(worker):
            key = worker if split else 0
            replacement = base/f"v{worker}"
            expected = base/f"old{worker}"
            start.wait()
            acknowledgements = []
            for _ in range(N//writers):
                begin = perf_counter_ns()
                busy = stale = 0
                rejected = []
                for attempt in range(256):
                    gen, counts = observe(d, f"w{worker}")
                    n = counts[key]+1
                    replacement.write_bytes(value(n))
                    # Include the same input file preparation in every case.
                    expected.write_bytes(value(n-1))
                    args = [str(gen), "replace", base/f"k{key}", replacement]
                    if op == "replace-if":
                        args = [base/f"k{key}", expected, replacement]
                    p = sp.run([EXE, op, *args], cwd=d, capture_output=True, timeout=15)
                    if p.returncode == 0:
                        acknowledgements.append({"from": gen, "seen": counts, "gen": int(p.stdout),
                            "key": key, "value": n, "busy": busy, "stale": stale,
                            "rejected": rejected, "ns": perf_counter_ns()-begin})
                        break
                    require(p.returncode in (9, 10) and not p.stdout, (p.returncode, p.stdout))
                    rejected.append((gen, counts))
                    busy += int(p.returncode == 9)
                    stale += int(p.returncode == 10)
                    sleep(min(attempt+1, 8)*0.0005)
                else:
                    raise AssertionError("retry budget exhausted")
            return acknowledgements

        with ThreadPoolExecutor(max_workers=READERS+writers) as pool:
            readers = [pool.submit(reader, i) for i in range(READERS)]
            futures = [pool.submit(writer, i) for i in range(writers)]
            begin = perf_counter_ns()
            start.wait()
            try:
                logs = [f.result() for f in futures]
                duration = perf_counter_ns()-begin
            finally:
                done.set()
            observations = [r.result() for r in readers]
        result = dict(mode=op, split=split, ns=duration, writers=logs, readers=observations,
                      bytes=sum(p.stat().st_size for p in d.rglob("*") if p.is_file()),
                      dirs=len(list(d.glob("g*"))), pending=len(list(d.glob("pending.*"))))
        gen, expected = replay(result)
        verify(EXE, d, gen, expected)
        return result


def summary(row):
    replay(row)
    writes = [w for worker in row["writers"] for w in worker]
    ms = sorted(w["ns"]/1e6 for w in writes)
    busy, stale = (sum(w[k] for w in writes) for k in ("busy", "stale"))
    previous = 1
    advanced = 0
    for w in sorted(writes, key=lambda w: w["gen"]):
        advanced += int(w["from"] != previous)
        previous = w["gen"]
    return dict(mode=row["mode"], advanced=advanced, writers=len(row["writers"]), split=row["split"],
                scans=sum(map(len, row["readers"])), busy=busy, stale=stale,
                tps=round(N*1e9/row["ns"], 1), p50=round(ms[ceil(N*0.5)-1], 2),
                p99=round(ms[ceil(N*0.99)-1], 2), bytes=row["bytes"], dirs=row["dirs"],
                pending=row["pending"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", action="store_true")
    if parser.parse_args().report:
        results = json.loads(OUT.read_text())
        require([(r["mode"], len(r["writers"]), r["split"]) for r in results] ==
                CASES+CASES[::-1], "wrong conditions")
        for result in results:
            print(summary(result))
    else:
        results = []
        for case in CASES+CASES[::-1]:
            result = run(*case)
            print(summary(result), flush=True)
            results.append(result)
        OUT.write_text(json.dumps(results)+"\n")


if __name__ == "__main__":
    main()
