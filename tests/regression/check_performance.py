"""Re-run the existing paired workload without replacing platform measurements."""
import argparse
import json
from pathlib import Path
import platform

from benchmarks.workloads import platform_probe as probe
from benchmarks.workloads.compare_tree_wal import check
from tools.reporting.report_tree_wal import stats


def results(folder, size, engine):
    system = platform.system()
    samples = []
    for run in (1, 2):
        path = folder/f"{system}-{size}-{run}-{engine}.json"
        d = json.loads(path.read_text())
        probe.audit(d)
        check((system,platform.machine(),size,run,engine,probe.fingerprint(size,run)) ==
              tuple(d[k] for k in ("system","machine","rows","run","engine","digest")),path)
        samples.extend(d["samples"])
    return {op: stats(x["ns"] for x in samples if x["op"]==op) for op in probe.OPS}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes",type=int,nargs="+",choices=probe.SIZES,default=probe.SIZES)
    parser.add_argument("--out",type=Path,default=probe.ROOT/"out/regression",help="separate regression output directory")
    parser.add_argument("--baseline",type=Path,help="previous platform or regression directory")
    parser.add_argument("--report-only",action="store_true",help="audit saved measurements")
    args = parser.parse_args()
    probe.OUT = args.out.resolve()
    if probe.OUT == (probe.ROOT/"out/platform").resolve():
        parser.error("preserve platform measurements")
    if args.baseline and args.baseline.resolve()==probe.OUT.resolve():
        parser.error("use a separate baseline directory")
    if not args.report_only:
        probe.measure(args.sizes,False)
    failed = []
    for n in args.sizes:
        native, pg = (results(probe.OUT,n,e) for e in probe.ENGINES)
        previous = results(args.baseline,n,"elastic") if args.baseline else None
        for op in probe.OPS:
            for metric in ("median_ms","p95_ms","p99_ms"):
                a,b = native[op][metric],pg[op][metric]
                old = previous[op][metric] if previous else None
                print(n,op,metric,f"Naxus={a:.3f} PG={b:.3f}",
                      f"baseline={old:.3f}" if previous else "")
                if a>b:
                    failed.append((n,op,metric,"PostgreSQL"))
                if previous and a>old:
                    failed.append((n,op,metric,"baseline"))
    if failed:
        raise SystemExit(f"slower samples (review before adoption): {failed}")


if __name__=="__main__":
    main()
