"""Compare 16-row scans after reopening a DB larger than the value cache."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory

from benchmarks.workloads.embedded import ROOT, build, digest
from tests.embedded.check_transactions import verify

APP = ROOT/"benchmarks/embedded_range"
EXPECTED = {i.to_bytes(2, "big"): i.to_bytes(2, "big")+bytes(30) for i in range(4096)}


def measure(exe, work, permuted):
    with TemporaryDirectory(dir=work) as tmp:
        root = Path(tmp)
        raw = sp.check_output([exe], cwd=root, timeout=60,
                              env=dict(os.environ, KV_PERMUTED=str(int(permuted)), TMPDIR=tmp))
        ns = list(map(int, raw.split()))
        assert len(ns) == 512 and min(ns) > 0
        verify(root/"store", EXPECTED, len(EXPECTED))
        return ns


def summarize(runs):
    ordered = [sorted(row) for row in runs]
    return dict(p50=median(a[255] for a in ordered)/1000,
                p95=median(a[486] for a in ordered)/1000,
                p99=median(a[506] for a in ordered)/1000,
                maximum=max(a[-1] for a in ordered)/1000)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--rounds", type=int, default=8)
    parser.add_argument("--baseline", type=Path, help="trusted previous build of embedded_range")
    args = parser.parse_args()
    if not __debug__ or args.rounds < 1:
        parser.error("enable assertions and use at least one round")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sources = [p for folder in (ROOT/"src", APP) for p in folder.rglob("*") if p.is_file()]
    sources += [ROOT/"tools/build/embedded.py", Path(__file__).resolve()]
    meta = dict(time=datetime.now().astimezone().isoformat(), os=platform.platform(),
                sdk=digest(args.sdk/"bin/naxus-compiler"), rounds=args.rounds,
                source_sha256={str(p.relative_to(ROOT)): digest(p) for p in sorted(sources)})
    with TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        binaries = {}
        if args.baseline:
            binaries["baseline"] = args.baseline.resolve(strict=True)
        binaries["current"] = work/"app"
        build(args.sdk, APP, binaries["current"])
        meta["binaries"] = {name: digest(path) for name, path in binaries.items()}
        (out/"environment.json").write_text(json.dumps(meta, indent=2)+"\n")
        summary = {}
        for kind in ("ordered", "permuted"):
            runs = {name: [] for name in binaries}
            for i in range(args.rounds):
                order = list(binaries)
                if i % 2:
                    order.reverse()
                for name in order:
                    ns = measure(binaries[name], work, kind == "permuted")
                    runs[name].append(ns)
                    (out/f"{kind}-{i+1:02}-{name}.json").write_text(json.dumps(ns)+"\n")
            summary[kind] = {name: summarize(rows) for name, rows in runs.items()}
            print(kind, "us", summary[kind], flush=True)
        assert all(digest(ROOT/file) == sha for file,sha in meta["source_sha256"].items())
        (out/"summary.json").write_text(json.dumps(summary, indent=2)+"\n")


if __name__ == "__main__":
    main()
