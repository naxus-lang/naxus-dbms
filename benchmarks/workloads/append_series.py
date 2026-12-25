"""100 interleaved synchronous batches against the previous release and PostgreSQL."""
import argparse
import csv
import json
from pathlib import Path
import shutil
from statistics import median
import subprocess as sp
from tempfile import TemporaryDirectory
import time

from tools.build.build import build, ROOT
from tests.fixtures.cluster import cluster
from benchmarks.workloads.compare import SIZES, EXE, rows, identical

BASE = "2300583ff4773fab4cda47be045a93b5b442487c"
ORDER = ("prior", "nx", "pg")
RUNS = 100
STEP = 1000
RAW = ROOT/"out/append-series.jsonl"


def baseline(sdk, project):
    for name in ("naxus.toml", "io.c", "src/main.nx", "src/bulk-tree.nx", "src/tree-reader.nx",
                 "src/io-ffi.nx", "src/buffers.nx"):
        p = project/name
        p.parent.mkdir(exist_ok=True)
        p.write_bytes(sp.check_output(["git", "show", BASE+":bulk/"+name], cwd=ROOT))
    build(sdk, project=project, source=project)
    return project/"out/release/kv-bulk"


def native(exe, d, mode, source, dest):
    with source.open("rb") as f, dest.open("wb") as out:
        start = time.perf_counter_ns()
        p = sp.run([exe, mode], stdin=f, stdout=out, stderr=sp.PIPE, cwd=d, check=True)
        wall = time.perf_counter_ns()-start
    return dict(json.loads(p.stderr), wall_ns=wall)


def run_size(db, n, executables):
    d = db.root
    initial, batch, output = d/"base.copy", d/"batch.copy", d/"output.copy"
    rows(initial, [(1, n)])
    for k, exe in executables.items():
        (d/k).mkdir()
        m = native(exe, d/k, "load", initial, output)
        if m["rows"] != n:
            raise ValueError(m)
    db.sql("BEGIN; CREATE TABLE kv(k bytea NOT NULL,v bytea NOT NULL); "
           f"COPY kv FROM '{initial}' (FORMAT binary); ALTER TABLE kv ADD PRIMARY KEY(k); COMMIT;")
    db.sql("CHECKPOINT")
    db.sql("ANALYZE kv")
    result = dict(n=n, samples=[], before=sizes(db))
    for i in range(RUNS):
        first = n+i*STEP+1
        rows(batch, [(first, first+STEP-1)])
        start = i % len(ORDER)
        for k in ORDER[start:]+ORDER[:start]:
            if k == "pg":
                m = db.timed(f"BEGIN; COPY kv FROM '{batch}' (FORMAT binary); COMMIT;")
            else:
                m = native(executables[k], d/k, "append", batch, output)
                if m["rows"] != first+STEP-1:
                    raise ValueError(m)
            result["samples"].append(dict(engine=k, batch=i+1, ns=m["ns"], wall_ns=m["wall_ns"]))
    result["after"] = sizes(db)
    db.ctl("-m", "fast", "restart")
    final = n+RUNS*STEP
    # Regenerate the entire expected stream independently of the actual stores.
    rows(initial, [(1, final)])
    for k, exe in executables.items():
        m = native(exe, d/k, "scan", initial, output)
        if m["rows"] != final:
            raise ValueError(m)
        identical(initial, output)
        output.unlink()
        shutil.rmtree(d/k)
    db.sql(f"COPY (SELECT k,v FROM kv ORDER BY k) TO '{output}' (FORMAT binary)")
    identical(initial, output)
    output.unlink()
    db.sql("DROP TABLE kv")
    result["verified"] = final
    print(n, "all three verified", final, flush=True)
    return result


def sizes(db):
    return dict(pg=int(db.sql("SELECT pg_total_relation_size('kv')")),
                **{k: sum(p.stat().st_size for p in (db.root/k).iterdir()) for k in ORDER[:2]})


def run(sdk):
    with TemporaryDirectory() as tmp:
        prior = baseline(sdk, Path(tmp))
        with cluster() as db, RAW.open("w") as f:
            print(json.dumps({"prior": BASE, "pg": db.sql("SELECT version()")}), file=f, flush=True)
            for n in SIZES:
                result = run_size(db, n, dict(prior=prior, nx=EXE))
                print(json.dumps(result), file=f, flush=True)


def report():
    version, *runs = map(json.loads, RAW.read_text().splitlines())
    if version["prior"] != BASE or [r["n"] for r in runs] != list(SIZES):
        raise ValueError("missing scale or different baseline")
    path = ROOT/"out/append-series.csv"
    with path.open("w") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["initial_rows", "engine", "commits", "p50_ms", "p95_ms", "p99_ms",
                      "max_ms", "mean_ms", "wall_p50_ms", "before_bytes", "after_bytes", "verified"])
        for r in runs:
            n = r["n"]
            if r["verified"] != n+STEP*RUNS or len(r["samples"]) != RUNS*len(ORDER):
                raise ValueError("missing results")
            for i in range(RUNS):
                block = r["samples"][i*3:i*3+3]
                if [s["engine"] for s in block] != [ORDER[(i+j)%3] for j in range(3)]:
                    raise ValueError("unexpected order")
                if any(s["batch"] != i+1 or not 0 < s["ns"] <= s["wall_ns"] for s in block):
                    raise ValueError(block)
            for k in ORDER:
                runs_k = [s for s in r["samples"] if s["engine"] == k]
                times = sorted(s["ns"] for s in runs_k)
                wall = median(s["wall_ns"] for s in runs_k)
                # Conventional median, nearest-rank upper percentiles for exactly 100 samples.
                out.writerow([n,k,RUNS]+[x/1e6 for x in (median(times), times[94], times[98],
                             times[-1], sum(times)/RUNS, wall)]+[r["before"][k],r["after"][k],r["verified"]])
    print(path.read_text(), end="")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk", type=Path)
    args = parser.parse_args()
    if args.sdk:
        run(args.sdk)
    report()
