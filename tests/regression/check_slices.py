"""Exercise each mutation independently, including with a delayed writer."""
import csv
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from tools.build.build import build, ROOT
from research.storage import trial_output
from benchmarks.workloads.compare_tree_wal import check
from research.wal.elastic_stall import trial
from tools.reporting.report_tree_wal import stats


def main():
    records = []
    with TemporaryDirectory() as tmp:
        project = Path(tmp)
        shutil.copyfile(ROOT/"naxus.toml", project/"naxus.toml")
        shutil.copytree(ROOT/"src", project/"src")
        build(ROOT/".work/sdk", project=project, faults=True)
        exe = project/"out/release/kv-bulk"
        for op in ("insert", "update", "delete"):
            for delay,disable in ((0,False),(1000,False),(1000,True)):
                samples = []
                deferred = []
                for run in (1, 2):
                    with TemporaryDirectory() as directory:
                        batch, info = trial(exe, Path(directory), run, "wal-elastic", delay, op, disable)
                    samples.extend(batch)
                    deferred.append(info["deferred"])
                    if delay:
                        check(info["jobs"] >= 2, ("no second generation", op, info))
                        if not disable or op != "update":
                            check(info["deferred"] > 0, ("deferral not exercised", info))
                        else:
                            check(not info["deferred"] and info["max_join_ms"] > 0, ("no join", op, info))
                record = dict(operation=op,disable_update=int(disable),delay_ms=delay,run1_deferred=deferred[0],
                              run2_deferred=deferred[1],**stats(x["ns"] for x in samples))
                records.append(record)
                print(record,flush=True)
    dest = trial_output(ROOT, "slices")
    dest.mkdir(parents=True,exist_ok=True)
    with (dest/"slices.csv").open("w",newline="") as stream:
        writer = csv.DictWriter(stream,records[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


if __name__ == "__main__":
    main()
