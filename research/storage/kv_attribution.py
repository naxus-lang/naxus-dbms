"""Replay identical KV batches on historical builds and the current working tree."""
import itertools
import json
from statistics import median
from tools.build.build import ROOT, build
from benchmarks.workloads.managed_native import baseline, native_trial
from benchmarks.workloads.managed_probe import workload
from benchmarks.workloads.platform_probe import fingerprint, OPS, audit
from tools.reporting.report_tree_wal import stats
import platform

OUT = ROOT/"out/kv-attribution"
KEYS = ("ns","cpu_ns","read_ns","sync_ns","append_ns","input_ns","join_ns","launch_ns")


def describe(tag, paths):
    rows = [x for path in paths for x in json.loads(path.read_text())["samples"]]
    for op in OPS:
        xs = sorted((x for x in rows if x["op"] == op), key=lambda x:x["ns"])
        detail = {k:round(median(x[k] for x in xs)/1e6,4) for k in KEYS}
        y = xs[(99*len(xs)+99)//100-1]
        print(tag,op,stats(x["ns"] for x in xs),detail,"p99",
              {k:round(y[k]/1e6,4) for k in KEYS},flush=True)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    sdk = ROOT/".work/sdk"
    variants = {"ca0649c":OUT/"platform", "04a37ce":OUT/"integrated",
                "working":ROOT/"out/release/kv-bulk"}
    for name,path in variants.items():
        if name != "working":
            baseline(sdk, name, path)
        else:
            build(sdk)
    for run in range(12):
        seed = (run//6)+1
        # All six permutations for each fixed input.
        for tag in list(itertools.permutations(variants))[run%6]:
            print(run, tag,flush=True)
            d = native_trial(100000,seed,"elastic",workload,service="wal-elastic",binary=variants[tag])
            d.update(engine="elastic",system=platform.system(),machine=platform.machine(),run=seed,
                     rows=100000,digest=fingerprint(100000,seed))
            audit(d)
            (OUT/f"{tag}-{run}.json").write_text(json.dumps(d)+"\n")
    for tag in variants:
        describe(tag, sorted(OUT.glob(f"{tag}-*.json")))
    for tag in ("platform","regression"):
        past = sorted((ROOT/"out"/tag).glob("Darwin-100000-*-elastic.json"))
        if len(past) == 2:
            describe(tag,past)


if __name__=="__main__":
    main()
