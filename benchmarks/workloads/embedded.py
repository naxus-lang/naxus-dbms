"""macOS embedded KV latency and capacity. No existing database is opened."""
import argparse
from contextlib import contextmanager, nullcontext
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import select
from statistics import median
import subprocess as sp
import sys
from tempfile import TemporaryDirectory

from tests.embedded.check_transactions import verify
from tools.build.embedded import ROOT, build

MODES = ("persistent", "temporary", "memory", "postgres")
OPS = ("get", "range16", "update", "insert", "delete", "batch4")
EXPECTED = {bytes([i // 256, i % 256]): bytes([43 if i < 256 else 8])+bytes(range(1, 32))
            for i in range(258)}
POINTS = ["start", "loaded"] + [
    f"{stage}_{op}" for stage in ("warm", "first", "second")
    for op in ("get", "range16", "update", "insert_delete", "batch4")] + ["closed"]


def output(*cmd, **kw):
    return sp.check_output(cmd, text=True, **kw).strip()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@contextmanager
def postgres(root, bindir, env):
    # No TCP listener or ambient PG settings. Only this private instance runs.
    base = root/"pgdata"
    with TemporaryDirectory(dir="/private/tmp", prefix="kv-pg-") as sock:
        sp.run([bindir/"initdb", "-D", base, "-U", "postgres", "-A", "trust", "--no-locale",
                "--encoding=UTF8"], env=env, stdout=sp.DEVNULL, check=True, timeout=60)
        ctl = [bindir/"pg_ctl", "-D", base, "-w"]
        sp.run(ctl+["-l", root/"pg.log", "-o", f"-h '' -k {sock} -p 5432", "start"],
               check=True, env=env, stdout=sp.DEVNULL)
        try:
            yield [sock]
            rows = output(bindir/"psql", "-XAt", "-h", sock, "-p", "5432", "-U", "postgres",
                          "-d", "postgres", "-c", "SELECT encode(k,'hex'),encode(v,'hex') FROM kv ORDER BY k",
                          env=env, timeout=10)
            assert rows.splitlines() == [f"{k.hex()}|{v.hex()}" for k, v in EXPECTED.items()]
        finally:
            sp.run(ctl+["-m", "fast", "stop"], check=True, env=env, stdout=sp.DEVNULL)


def measure(exe, mode, root, bindir):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env.update(KV_MODE=str(mode), TMPDIR=str(root))
    server = postgres(root, bindir, env) if mode == 3 else nullcontext([])
    points = {}
    settings = {}
    with server as args, sp.Popen([exe, *args], cwd=root, env=env, stdin=sp.PIPE,
                                  stdout=sp.PIPE, bufsize=0) as p:
        try:
            for i, label in enumerate(POINTS):
                assert select.select([p.stdout], [], [], 30)[0], label
                relation = None
                if mode == 3 and 0 < i < 17:
                    tag, size = p.stdout.readline().split()
                    assert tag == b"relation"
                    relation = int(size)
                index, rss, peak, heap, size, allocated = map(int, p.stdout.readline().split())
                assert index == i and rss > 0 and heap > 0
                if mode == 0:
                    files = [f.stat() for f in (root/"store").rglob("*") if f.is_file()]
                    size = sum(f.st_size for f in files)
                    logs = root/"store/wal.d"
                    wal_bytes = sum(f.stat().st_size for f in logs.glob("*"))
                    allocated = sum(f.st_blocks*512 for f in files)
                if mode in (1, 2):
                    assert not list(root.iterdir())
                    assert (size > 0) == (mode == 1 and 0 < i < 17)
                points[label] = dict(rss=rss, peak_rss=peak, heap=heap, file_bytes=size,
                                     allocated=allocated, relation=relation)
                if mode == 0:
                    points[label]["wal_bytes"] = wal_bytes
                p.stdin.write(b"K")
            raw, _ = p.communicate(timeout=20)
            assert p.returncode == 0, (mode, p.returncode)
            if mode == 3:
                sql = ("SELECT name, setting FROM pg_settings WHERE name IN "
                       "('fsync','synchronous_commit','full_page_writes','wal_sync_method',"
                       "'synchronous_standby_names')")
                rows = output(bindir/"psql", "-XAt", "-h", args[0], "-p", "5432",
                              "-U", "postgres", "-d", "postgres", "-c", sql, env=env, timeout=10)
                settings = dict(row.split("|", 1) for row in rows.splitlines())
                assert len(settings)==5 and not settings["synchronous_standby_names"]
        finally:
            if p.poll() is None:
                p.kill()
    series = {}
    lines = raw.splitlines()
    live = {}
    if mode != 3:
        live = dict(zip(("before_get", "result", "before_batch", "pending", "rollback"),
                        map(int, lines.pop(0).split()), strict=True))
        assert min(live.values()) > 0
    close_ns = None
    if lines[0].startswith(b"close "):
        close_ns = int(lines.pop(0).split()[1])
        assert close_ns > 0
    for op, line in zip(OPS, lines, strict=True):
        values = list(map(int, line.split()))
        assert len(values) == 528 and min(values) > 0
        series[op] = values
    if mode == 0:
        # Initial 258 commits, then one update, insert, delete and group per iteration.
        verify(root/"store", EXPECTED, 258+4*528)
    elif mode in (1, 2):
        assert not list(root.iterdir())
    return dict(mode=MODES[mode], points=points, live=live, ns=series, close_ns=close_ns, postgres=settings)


def summarize(runs):
    summary = {}
    for mode in dict.fromkeys(r["mode"] for r in runs):
        group = [r for r in runs if r["mode"] == mode]
        latency = {}
        for op in OPS:
            samples = [sorted(r["ns"][op][16:]) for r in group]
            latency[op] = {f"p{p}": median(s[math.ceil(len(s)*p/100)-1] for s in samples)/1000
                           for p in (50, 95, 99)}
            latency[op]["round_p50"] = [s[255]/1000 for s in samples]
        sizes = {label: {key: median(r["points"][label][key] for r in group)
                         for key, value in group[0]["points"][label].items() if value is not None}
                 for label in POINTS}
        live = {key: median(r["live"][key] for r in group) for key in group[0]["live"]}
        summary[mode] = dict(us=latency, bytes=sizes, live_heap=live)
        if all(r.get("close_ns") for r in group):
            summary[mode]["close_us"] = median(r["close_ns"] for r in group)/1000
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--baseline", type=Path, help="trusted previous build of this same app")
    args = parser.parse_args()
    if not __debug__ or args.rounds < 1:
        parser.error("enable assertions and use at least one round")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    meta = dict(time=datetime.now().astimezone().isoformat(), os=platform.platform(),
                cpu=output("sysctl", "-n", "machdep.cpu.brand_string"),
                python=sys.version, cc=output("cc", "--version").splitlines()[0],
                head=output("git", "rev-parse", "HEAD", cwd=ROOT),
                sdk=digest(args.sdk/"bin/naxus-compiler"), rounds=args.rounds,
                warmup=16, measured=512)
    with TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        app = work/"app"
        build(args.sdk, ROOT/"benchmarks/embedded", app)
        meta["app"] = digest(app)
        if args.baseline:
            baseline = args.baseline.resolve(strict=True)
            meta["baseline"] = digest(baseline)
        sources = [ROOT/"src", ROOT/"benchmarks/embedded"]
        files = [f for d in sources for f in d.rglob("*") if f.is_file()]
        files += [ROOT/"benchmarks/drivers/embedded_pg.c", ROOT/"tools/build/embedded.py",
                  Path(__file__).resolve()]
        meta["source_sha256"] = {str(f.relative_to(ROOT)): digest(f) for f in sorted(files)}
        bindir = None
        if args.postgres:
            bindir = Path(output("pg_config", "--bindir"))
            meta["postgres"] = output(bindir/"postgres", "--version")
            sp.run(["cc", "-O2", "-Wall", "-Wextra", "-Werror",
                    "-I"+output("pg_config", "--includedir"), ROOT/"benchmarks/drivers/embedded_pg.c",
                    ROOT/"benchmarks/embedded/host.c", "-L"+output("pg_config", "--libdir"),
                    "-lpq", "-o", work/"pg"], check=True)
        (out/"environment.json").write_text(json.dumps(meta, indent=2)+"\n")
        runs = []
        modes = list(range(4 if args.postgres else 3))
        for i in range(args.rounds):
            offset = (i//2) % len(modes)
            order = modes[offset:]+modes[:offset]
            # Keep old and new adjacent, reversing both the mode and build order.
            trials = []
            for mode in order:
                if args.baseline and mode != 3:
                    trials.append((mode, baseline, "baseline-"+MODES[mode]))
                trials.append((mode, work/"pg" if mode == 3 else app, MODES[mode]))
            if i % 2:
                trials.reverse()
            for position, (mode, binary, label) in enumerate(trials, 1):
                with TemporaryDirectory(dir=work) as root:
                    result = measure(binary, mode, Path(root), bindir)
                result.update(mode=label, round=i+1, order=position)
                (out/f"{i+1:02}-{label}.json").write_text(json.dumps(result)+"\n")
                runs.append(result)
                print(i+1, label, "OK", flush=True)
        assert all(digest(ROOT/file)==sha for file,sha in meta["source_sha256"].items())
        (out/"summary.json").write_text(json.dumps(summarize(runs), indent=2)+"\n")


if __name__ == "__main__":
    main()
