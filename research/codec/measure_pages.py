"""End-to-end Release timings and file lengths for whole-file vs immutable leaf updates."""
import argparse
from itertools import product
import json
from pathlib import Path
import re
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from check import ROOT, pack, require, total
from check_pages import BUDGETS, audit, change, directory, init, scan
from check_files import run

EXE = ROOT/"out/release/kv-copy"
RESULT = ROOT/"out/pages.json"
MODES = (0, *BUDGETS)
WARM, ROUNDS = 2, 9
# Sorted rows. Each replacement changes a single byte of the last value.
CASES = {
    "short": [(bytes([k]), bytes([k])*64) for k in range(256)],
    "medium": [(bytes([k]), bytes([k])*1024) for k in range(256)],
    "dense": [(bytes([k]), bytes([k])*(4085-(k < 21))) for k in range(256)],
    "long": total(1048564)+[(b"\xff", b"\0")],
}
OPS = tuple((n, op) for n in MODES for op in ("get", "replace", "scan") if n or op != "scan")


def prepare(d, rows, budget):
    d.mkdir()
    key, old = rows[-1]
    value = old[:-1]+bytes([old[-1] ^ 1])
    for name, data in [("input", pack(rows)), ("probe", key), ("new", value)]:
        (d/name).write_bytes(data)
    if budget:
        init(EXE, d, dict(rows), budget)
        # Compare to the same sorted COPY stream after the initial load.
        scan(EXE, d, 1, dict(rows))
        (d/"initial").unlink()
    return value


def snapshot_bytes(d, generation):
    base = d/f"g{generation}"
    desc = directory(d, generation)
    size = (base/"root").stat().st_size
    return [len(desc), size, size+sum(r[2] for r in desc)]


def one(d, rows, budget, op, value, rss):
    if op == "scan":
        cmd = ["page-scan", "1", "answer"]
    elif op == "get":
        cmd = ["page-get", "1", "probe", "answer"] if budget else ["get", "input", "probe", "answer"]
    elif budget:
        cmd = ["page-replace", "1", "2", "probe", "new"]
    else:
        cmd = ["edit", "input", "answer", "replace", "probe", "new"]
    argv = [EXE, *cmd]
    if rss:
        argv = ["/usr/bin/time", "-l", *argv]
    wall = time.time_ns()
    start = time.perf_counter_ns()
    p = sp.run(argv, cwd=d, timeout=30, check=True, capture_output=True)
    ns = time.perf_counter_ns()-start
    require(ns > 0 and abs(time.time_ns()-wall-ns) <= 10**9, "clock discontinuity")
    require(p.stdout == (b"replace\n" if cmd[0] == "edit" else b""), cmd)
    written = 0
    if op == "replace" and budget:
        updated = dict(rows)
        updated[rows[-1][0]] = value
        audit(d, 2, updated, budget)
        files = list((d/"g2").iterdir())
        require(len(files) == 2, "expected one new leaf and one root")
        written = sum(f.stat().st_size for f in files)
        for f in files:
            f.unlink()
        (d/"g2").rmdir()
    else:
        data = (d/"answer").read_bytes()
        expected = rows[-1][1] if op == "get" else pack(rows)
        if op == "replace":
            expected = pack(rows[:-1]+[(rows[-1][0], value)])
            written = len(data)
        require(data == expected, ("result", cmd))
        (d/"answer").unlink()
    if rss:
        match = re.search(rb"(\d+)\s+maximum resident set size", p.stderr)
        require(match is not None, ("RSS", p.stderr[:200]))
        return int(match[1]), written
    require(not p.stderr, p.stderr[:200])
    return ns, written


def measure():
    records = []
    for case, rows in CASES.items():
        print(case, flush=True)
        with TemporaryDirectory() as tmp:
            dirs = {n: Path(tmp)/str(n) for n in MODES}
            values = {n: prepare(d, rows, n) for n, d in dirs.items()}
            for trial, order in enumerate((OPS, OPS[::-1])):
                for i in range(-WARM, ROUNDS):
                    for n, op in order:
                        ns, written = one(dirs[n], rows, n, op, values[n], False)
                        if i >= 0:
                            records.append([case, n, op, trial, i, ns, written])
            for n, op in OPS:
                rss, written = one(dirs[n], rows, n, op, values[n], True)
                records.append([case, n, op, 2, 0, rss, written])
            for n, d in dirs.items():
                if n:
                    audit(d, 1, dict(rows), n)
                require((d/"input").read_bytes() == pack(rows), "source changed")
    return records


def history():
    # Keep every version. Distinguish bytes reachable by the last root
    # from all regular files still retained by the caller.
    results = []
    for case, budget in product(CASES, MODES):
        rows = CASES[case]
        with TemporaryDirectory() as tmp:
            d = Path(tmp)
            state = dict(rows)
            if budget:
                init(EXE, d, state, budget)
            else:
                (d/"v1").write_bytes(pack(rows))
            writes = []
            for i in range(64):
                k = rows[(i*73) % len(rows)][0]
                value = state[k][:-1]+bytes([state[k][-1] ^ 1])
                if budget:
                    require(change(EXE, d, i+1, state, "replace", k, value) == 0, i)
                    refs = audit(d, i+2, state, budget)
                    leaf = max(r for r in refs if r[0] <= k)
                    require(leaf[1] == f"g{i+2}/p0", i)
                    writes.append(leaf[2] + (d/f"g{i+2}/root").stat().st_size)
                else:
                    (d/"key").write_bytes(k)
                    (d/"new").write_bytes(value)
                    run(EXE, d, ["edit", f"v{i+1}", f"v{i+2}", "replace", "key", "new"], stdout=b"replace\n")
                    state[k] = value
                    writes.append((d/f"v{i+2}").stat().st_size)
                    require((d/f"v{i+2}").read_bytes() == pack(state.items()), i)
            if budget:
                scan(EXE, d, 65, state)
                scan(EXE, d, 1, dict(rows))
                paths = list(d.glob("g*/*"))
                live = snapshot_bytes(d, 65)[2]
            else:
                require((d/"v1").read_bytes() == pack(rows), "initial version changed")
                paths = list(d.glob("v*"))
                live = (d/"v65").stat().st_size
            results.append([case, budget, live, writes, len(paths), sum(p.stat().st_size for p in paths),
                            sum(p.stat().st_blocks*512 for p in paths)])
    return results


def report(result):
    samples, sizes = {}, {}
    for case, n, op, trial, i, amount, written in result["samples"]:
        key = case, (n, op), trial, i
        require(key not in samples and amount > 0, key)
        samples[key] = amount
        if op == "replace":
            require(written > 0 and sizes.setdefault((case, n), written) == written, key)
        else:
            require(written == 0, key)
    want = set(product(CASES, OPS, range(2), range(ROUNDS))) | set(product(CASES, OPS, [2], [0]))
    require(set(samples) == want, "coverage")
    labels = {0: "全件", 4096: "4 KiB", 8192: "8 KiB", 16384: "16 KiB"}
    names = dict(short="短", medium="中", dense="大", long="長")
    print("| 入力 | 保存単位 | 新規 B | 取得 ms | 上書き ms | 全件検査 ms | RSS MiB（取得・上書き・全件検査） |")
    print("|---|---|---:|---:|---:|---:|---:|")
    for case, n in product(CASES, MODES):
        values, memory = [], []
        for op in ("get", "replace", "scan"):
            if (n, op) in OPS:
                values.append(" / ".join(f"{median(samples[case,(n,op),t,i] for i in range(ROUNDS))/1e6:.3f}"
                                         for t in range(2)))
                memory.append(f"{samples[case,(n,op),2,0]/2**20:.2f}")
            else:
                values.append("—")
                memory.append("—")
        print(f"| {names[case]} | {labels[n]} | {sizes[case,n]:,} | "+" | ".join(values)+" | "+"・".join(memory)+" |")
    print()
    print("| 入力 | 保存単位 | 1 回平均 B | 最小〜最大 B | 最新世代の参照 B | 保持ファイル数 | 全世代の合計 B | 割当量 KiB |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    require([tuple(h[:2]) for h in result["history"]] == list(product(CASES, MODES)), "history coverage")
    for case, n, live, writes, count, stored, allocated in result["history"]:
        require(0 < live <= stored and allocated >= 0 and count >= 65, n)
        require(len(writes) == 64 and min(writes) > 0 and stored-live == sum(writes), ("history write accounting", n))
        print(f"| {names[case]} | {labels[n]} | {sum(writes)/64:,.0f} | {min(writes):,}〜{max(writes):,} | "
              f"{live:,} | {count:,} | {stored:,} | {allocated/1024:,.0f} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true")
    if parser.parse_args().report:
        report(json.loads(RESULT.read_text()))
    else:
        data = dict(samples=measure(), history=history())
        report(data)
        RESULT.write_text(json.dumps(data)+"\n")
