"""M29.3 process crashes, failures, and recovery. Run after build.py --faults."""
from contextlib import contextmanager
import errno
import json
import os
from pathlib import Path
import signal
import struct
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from build import ROOT
from check import pack, require
from check_pages import audit, checksum

OLD = {k: k*3000 for k in (b"a", b"c", b"e", b"z")}
NEW = {b"a": bytes(range(256))*256, b"e": OLD[b"e"], b"y": b"\xff\0", b"z": OLD[b"z"]}
INIT = ["init", "4096", "../base"]
CHANGE = ["apply", "1", "replace", "../a", "../large", "delete", "../c", "add", "../y", "../small"]
RECOVER = ["recover"]


def invoke(exe, d, args, code=0, **controls):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("KV_TEST_", "TX_"))}
    env.update({k: str(v) for k, v in controls.items()})
    run = sp.run([exe, *args], cwd=d, env=env, capture_output=True, timeout=15)
    require(run.returncode == code, (exe, args, controls, code, run.returncode, run.stdout, run.stderr[-500:]))
    if code in (-signal.SIGKILL, 8, 9, 10):
        require(not run.stdout, ("unexpected acknowledgement", run.stdout))
    return run


def success(exe, d, args, generation):
    run = invoke(exe, d, args)
    require(run.stdout == f"{generation}\n".encode(), (args, run.stdout))
    return run


def image(d):
    return {str(p.relative_to(d)): p.read_bytes() if p.is_file() else None for p in d.rglob("*")}


def verify(exe, d, generation, state, budget=4096):
    before = image(d)
    if not generation:
        require("CURRENT" not in before, "published incomplete init")
        for _ in range(2):
            invoke(exe, d, RECOVER, 7)
        invoke(exe, d, ["scan", "../out"], 7)
        require(not (d.parent/"out").exists(), "output from incomplete init")
        if before:
            invoke(exe, d, INIT, 10)
    else:
        root = before[f"g{generation}/root"]
        header = struct.pack(">4sIIII", b"NXTX", 1, generation, len(root), checksum(root[:-4]))
        require(before["CURRENT"] == header + struct.pack(">I", checksum(header)), "marker")
        audit(d, generation, state, budget)
        for _ in range(2):
            success(exe, d, RECOVER, generation)
            invoke(exe, d, ["scan", "../out"])
            out = d.parent/"out"
            require(out.read_bytes() == pack(sorted(state.items())), ("mixed state", generation))
            out.unlink()
    require(image(d) == before, "recovery changed data")


@contextmanager
def fixture(exe, generation, budget=4096):
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        d = base/"db"
        d.mkdir()
        for k in OLD.keys() | NEW.keys():
            (base/k.decode()).write_bytes(k)
        (base/"large").write_bytes(NEW[b"a"])
        (base/"small").write_bytes(NEW[b"y"])
        (base/"base").write_bytes(pack(sorted(OLD.items(), reverse=True)))
        if generation:
            success(exe, d, ["init", str(budget), "../base"], 1)
        if generation == 4:
            success(exe, d, CHANGE, 4)
        yield d


def events(run):
    lines = [s for s in run.stderr.decode().splitlines() if s.startswith("@")]
    result = []
    for i, line in enumerate(lines, 1):
        count, name, path = line.split()
        require(count == f"@{i}", line)
        result.append((name, path))
    return result


def check_order(trace, start, end):
    # Assert the exact file and directory barriers independently of the number
    # of read, write and verification callbacks on this execution.
    if not start:
        expected = ["g1/p0", "g1/p1", "g1/p2", "g1/p3", "g1/root", "g1"]
    elif start == 1:
        expected = [".", "g2/p0", "g2/root", "g2", "g3/root", "g3", "g4/p0", "g4/root", "g4"]
    else:
        expected = ["."]
    if start != end:
        expected += [f"pending.{end}", ".", "."]
        require(trace[-5:] == [("rename", f"pending.{end}"), ("renamed", "CURRENT"),
                              ("fsync", "."), ("synced", "."), ("before-ack", "-")], trace[-5:])
    require([p for name, p in trace if name == "fsync"] == expected, ("sync order", trace))
    require([p for name, p in trace if name == "synced"] == expected, "sync completion")
    require(sum(name == "rename" for name, _ in trace) == int(start != end), "publish count")


def crashes(exe, fault, args, start, end):
    with fixture(exe, start) as d:
        trace = events(success(fault, d, args, end))
        check_order(trace, start, end)
        verify(exe, d, end, NEW if end == 4 else OLD)
    flips = start != end
    boundary = trace.index(("renamed", "CURRENT")) + 1 if flips else len(trace) + 1
    failures = 0
    for i, (event, path) in enumerate(trace, 1):
        for mode in (["kill", "fail"] if event in ("fsync", "rename") else ["kill"]):
            with fixture(exe, start) as d:
                original = image(d)
                expected = end if i >= boundary else start
                if mode == "kill":
                    run = invoke(fault, d, args, -signal.SIGKILL, TX_KILL=i)
                else:
                    failures += 1
                    prior_sync = start and i == trace.index(("fsync", ".")) + 1
                    code = 8 if prior_sync or i >= boundary else 7
                    run = invoke(fault, d, args, code, TX_FAIL=i)
                require(events(run) == trace[:i], ("missed boundary", i, event, path))
                verify(exe, d, expected, NEW if expected == 4 else OLD)
                after = image(d)
                for k, v in original.items():
                    if k != "CURRENT" or expected == start:
                        require(after.get(k) == v, ("rewrote previous data", k))
                if start == 1:
                    # Retry with exactly the original base. Orphans are never reused.
                    if expected == 1:
                        new = int(invoke(exe, d, CHANGE).stdout)
                        require(new >= 4, new)
                        verify(exe, d, new, NEW)
                        latest = image(d)
                        require(all(latest.get(k) == v for k, v in after.items() if k != "CURRENT"), "reuse")
                    else:
                        invoke(exe, d, CHANGE, 10)
                        require(image(d) == after, "double commit")
    return dict(kills=len(trace), before=boundary-1, after=len(trace)-boundary+1,
                errors=failures, events=trace)


def io_failures(exe, fault):
    count = 0
    for path, offset in [("g2/p0", 4097), ("g2/root", 11), ("g3/root", 5),
                         ("g4/p0", 17), ("g4/root", 19), ("pending.4", 13)]:
        for mode in ("write-error", "zero", "close-error", "retry"):
            with fixture(exe, 1) as d:
                retry = mode == "retry"
                run = invoke(fault, d, CHANGE, 0 if retry else 7, KV_TEST_IO=mode,
                             TX_IO_PATH=path, KV_TEST_AT=offset)
                note = {"zero": "write-zero", "retry": "write-interrupted"}.get(mode, mode)
                require(note.encode() in run.stderr, ("missed injection", path, mode, run.stderr[-250:]))
                if mode in ("write-error", "zero"):
                    require((d/path).stat().st_size == offset, (path, mode))
                verify(exe, d, 4 if retry else 1, NEW if retry else OLD)
                count += 1
    for path in ("CURRENT", "g1/root", "g1/p3", "g2/p0", "g4/root"):
        with fixture(exe, 1) as d:
            run = invoke(fault, d, CHANGE, 7, KV_TEST_IO="read-error", TX_IO_PATH=path, KV_TEST_AT=9)
            require(b"read-error 9" in run.stderr, ("read injection", path))
            verify(exe, d, 1, OLD)
            count += 1
    return count


def corruption(exe):
    with fixture(exe, 4) as d:
        # Missing or corrupt metadata must never select another complete root.
        invoke(exe, d, ["apply", "4", "delete", "../z", "delete", "../z"], 4)
        require((d/"g5/root").exists(), "missing orphan")
        count = 0
        for name in ("CURRENT", "g4/root", "g2/p0", "g1/p3"):
            path = d/name
            raw = path.read_bytes()
            damaged = [None, raw+b"x", raw[:-1], b"", bytes([raw[0]^1])+raw[1:]]
            if name == "CURRENT":
                damaged += [raw[:i] for i in range(1, 23)]
                damaged += [raw[:i]+bytes([raw[i]^1])+raw[i+1:] for i in range(1, 24)]
                for pos, value in ((0, 0), (4, 2), (8, 0), (8, 1000000000), (8, 5), (12, 1), (16, 0)):
                    body = raw[:pos]+struct.pack(">I", value)+raw[pos+4:20]
                    damaged.append(body+struct.pack(">I", checksum(body)))
            for broken in damaged:
                if broken is None:
                    path.unlink()
                else:
                    path.write_bytes(broken)
                before = image(d)
                for args in (RECOVER, RECOVER, ["apply", "4", "delete", "../a"], ["scan", "../out"]):
                    invoke(exe, d, args, 7 if broken is None else 2)
                invoke(exe, d, INIT, 10)
                require(image(d) == before and not (d.parent/"out").exists(), ("corrupt", name))
                count += 1
            path.write_bytes(raw)
        verify(exe, d, 4, NEW)
        return count


def contention(exe):
    # Block the real writer inside its second operation. A second process
    # must not enter even if the first one has already created a valid root.
    with fixture(exe, 4) as d:
        fifo = d.parent/"pipe"
        os.mkfifo(fifo)
        args = ["apply", "4", "delete", "../z", "add", "../c", "../pipe"]
        with sp.Popen([exe, *args], cwd=d, stdout=sp.PIPE, stderr=sp.PIPE) as child:
            fd = None
            try:
                deadline = time.monotonic()+10
                while fd is None:
                    try:
                        fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
                    except OSError as e:
                        if e.errno != errno.ENXIO or time.monotonic() > deadline:
                            raise
                        time.sleep(0.01)
                require((d/"g5/root").exists(), "first operation")
                invoke(exe, d, ["apply", "4", "delete", "../a"], 9)
                invoke(exe, d, RECOVER, 9)
            finally:
                child.kill()
                output = child.communicate(timeout=5)
                if fd is not None:
                    os.close(fd)
            require(child.returncode == -signal.SIGKILL and output == (b"", b""), output)
        verify(exe, d, 4, NEW)
        success(exe, d, ["apply", "4", "delete", "../z"], 6)
        verify(exe, d, 6, {k: v for k, v in NEW.items() if k != b"z"})


def sequence(exe, fault):
    # Same size, shape and event ordinals on every iteration. Leave all stale
    # files in place and validate the full history of published values.
    with fixture(exe, 1) as d:
        state = dict(OLD)
        base = 1
        modes = ["ack", "before", "lost", "sync", "ack", "middle", "unknown", "rename"]
        for i, mode in enumerate(modes*8):
            keys = [b"a", b"e", b"z"]
            value = i.to_bytes(2, "big")*1500
            (d.parent/"next").write_bytes(value)
            ops = [s for k in keys for s in ("replace", "../"+k.decode(), "../next")]
            args = ["apply", str(base), *ops]
            target = max(int(p.name[1:]) for p in d.glob("g*"))+len(keys)
            if i == 0:
                trace = events(success(fault, d, args, target))
                positions = {
                    "before": trace.index(("rename", "pending.4"))+1,
                    "lost": trace.index(("before-ack", "-"))+1,
                    "sync": trace.index(("fsync", "g4/root"))+1,
                    "middle": trace.index(("synced", "g2"))+1,
                    "unknown": len(trace)-2,
                    "rename": trace.index(("rename", "pending.4"))+1,
                }
            elif mode == "ack":
                success(exe, d, args, target)
            else:
                pos = positions[mode]
                if mode in ("unknown", "sync", "rename"):
                    run = invoke(fault, d, args, 8 if mode == "unknown" else 7, TX_FAIL=pos)
                else:
                    run = invoke(fault, d, args, -signal.SIGKILL, TX_KILL=pos)
                require([n for n, p in events(run)] == [n for n, p in trace[:pos]], (i, mode))
            if mode in ("ack", "lost", "unknown"):
                state.update({k: value for k in keys})
                base = target
                invoke(exe, d, args, 10)
            verify(exe, d, base, state)
        return dict(attempts=64, published=32, generation=base, pending=len(list(d.glob("pending.*"))))


def functional(exe):
    for budget in (4096, 8192, 16384):
        with fixture(exe, 1, budget) as d:
            for tail, error in [(["delete", "../y"], 4), (["add", "../z", "../small"], 5),
                                (["replace", "../y", "../small"], 4), (["invalid"], 1),
                                (["delete", "../absent"], 7), (["delete", "../empty"], 2)]:
                (d.parent/"empty").write_bytes(b"")
                invoke(exe, d, ["apply", "1", "delete", "../a", *tail], error)
                verify(exe, d, 1, OLD, budget)
            success(exe, d, CHANGE, 10)
            verify(exe, d, 10, NEW, budget)
            invoke(exe, d, CHANGE, 10)
            invoke(exe, d, ["scan", "CURRENT"], 7)
            verify(exe, d, 10, NEW, budget)
            ops = [s for k in sorted(NEW) for s in ("delete", "../"+k.decode())]
            success(exe, d, ["apply", "10", *ops], 14)
            verify(exe, d, 14, {}, budget)
            success(exe, d, ["apply", "14", "add", "../a", "../empty",
                             "replace", "../a", "../small"], 16)
            verify(exe, d, 16, {b"a": NEW[b"y"]}, budget)


def main():
    results = {}
    for profile in ("debug", "release"):
        exe = ROOT/"out"/profile/"kv-tx"
        fault = exe.with_name("kv-tx-fault")
        functional(exe)
        contention(exe)
        print(profile, "3 sizes, aborts, stale retries, exclusive writer and external SIGKILL OK", flush=True)
        row = {}
        for args, start, end in [(INIT, 0, 1), (CHANGE, 1, 4), (RECOVER, 4, 4)]:
            report = crashes(exe, fault, args, start, end)
            print(profile, args[0], {k: v for k, v in report.items() if k != "events"}, flush=True)
            row[args[0]] = report
        row["sequence"] = sequence(exe, fault)
        print(profile, "single store", row["sequence"], flush=True)
        row["io"] = io_failures(exe, fault)
        row["corruption"] = corruption(exe)
        print(profile, "I/O", row["io"], "corruption", row["corruption"], "OK", flush=True)
        results[profile] = row
    require(results["debug"] == results["release"], "diverging trace")
    (ROOT/"out/recovery.json").write_text(json.dumps(results, indent=2)+"\n")


if __name__ == "__main__":
    main()
