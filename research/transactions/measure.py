"""End-to-end timings of 8 acknowledged writes vs one batch, plus recovery."""
import argparse
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
import time

from check_tx import ROOT, events, invoke, pack, require, success

OUTPUT = ROOT/"out/timing.json"
EXE = ROOT/"out/release/kv-tx"
REPS = 15


def sample(count, mode, trace=False):
    exe = EXE.with_name("kv-tx-fault") if trace else EXE
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        d = base/"db"
        d.mkdir()
        rows = {bytes([i]): bytes([i])*1024 for i in range(count)}
        (base/"base").write_bytes(pack(sorted(rows.items())))
        success(EXE, d, ["init", "4096", "../base"], 1)
        commands, ops = [], []
        if mode == "recover":
            commands.append((["recover"], 1))
        else:
            for i in range(8):
                key = bytes([i*count//8])
                value = b"\xff"+rows[key][1:]
                rows[key] = value
                (base/f"k{i}").write_bytes(key)
                (base/f"v{i}").write_bytes(value)
                change = ["replace", f"../k{i}", f"../v{i}"]
                if mode == "separate":
                    commands.append((["apply", str(i+1), *change], i+2))
                else:
                    ops.extend(change)
            if ops:
                commands.append((["apply", "1", *ops], 9))
        elapsed = 0
        runs = []
        for args, generation in commands:
            start = time.perf_counter_ns()
            run = invoke(exe, d, args)
            elapsed += time.perf_counter_ns()-start
            require(run.stdout == f"{generation}\n".encode(), "generation")
            runs.append(run)
        invoke(EXE, d, ["scan", "../result"])
        require((base/"result").read_bytes() == pack(sorted(rows.items())), "scan mismatch")
        written = sum(f.stat().st_size for f in d.glob("g*/*") if f.parent.name != "g1")
        if mode != "recover":
            written += len(commands)*(d/"CURRENT").stat().st_size
        if trace:
            syncs = sum(name == "synced" for run in runs for name, path in events(run))
            require(syncs == dict(recover=1, batch=28, separate=56)[mode], "sync count")
            return dict(bytes=written, syncs=syncs)
        return elapsed, written


def measure():
    results = {}
    for count in (16, 256):
        for mode in ("recover", "batch", "separate"):
            key = f"{count}/{mode}"
            results[key] = dict(**sample(count, mode, trace=True), ns=[[], []])
    keys = list(results)
    for trial, order in enumerate((keys, keys[::-1])):
        for key in order:
            count, mode = key.split("/")
            for i in range(REPS+2):
                elapsed, written = sample(int(count), mode)
                require(written == results[key]["bytes"], "different output size")
                if i >= 2:
                    results[key]["ns"][trial].append(elapsed)
    OUTPUT.write_text(json.dumps(results, indent=2)+"\n")


def report():
    data = json.loads(OUTPUT.read_text())
    require(len(data) == 6, "condition count")
    for count in (16, 256):
        for mode in ("recover", "batch", "separate"):
            key = f"{count}/{mode}"
            row = data[key]
            require(len(row["ns"]) == 2, key)
            times = []
            for group in row["ns"]:
                require(len(group) == REPS and min(group) > 0, key)
                times.append(round(median(group)/1e6, 3))
            print(key, row["syncs"], "fsync", row["bytes"], "bytes", *times, "ms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", action="store_true")
    if not parser.parse_args().report:
        measure()
    report()
