"""Validate latency experiments and emit per-condition and per-phase CSVs."""
import argparse
import csv
import json
from statistics import median

from benchmarks.workloads.compare_edits import ROOT, BATCH, SERIES, SIZES
from research.storage.latency_probe import CASES, PHASES

OUT = ROOT/"out"
WAL = ("wal_bytes", "flushed", "fpi", "wal_writes", "wal_write_bytes", "wal_init_bytes",
       "wal_write_ms", "wal_syncs", "wal_sync_ms", "relation_bytes", "relation_syncs",
       "relation_sync_ms", "checkpoints")


def read(engine, smoke):
    name = "latency-"+engine+("-smoke" if smoke else "")+".jsonl"
    with (OUT/name).open() as f:
        meta, *rows = map(json.loads, f)
    runs = (1,) if smoke else (1,2)
    n = SIZES[0] if smoke else SIZES[-1]
    if engine=="nx":
        if meta["cases"]!=list(CASES) or meta["wait"]!=(0.1 if smoke else 10):
            raise ValueError(meta)
        expected = [(run,c) for run in runs for c in (CASES if run==1 else CASES[::-1])]
    else:
        if any(meta[k]!="on" for k in ("fsync","synchronous_commit","full_page_writes",
                                      "track_wal_io_timing","track_io_timing")):
            raise ValueError(meta)
        if meta["wal_sync_method"]!="fsync" or meta["autovacuum"]!="off":
            raise ValueError(meta)
        expected = [(run,"pg") for run in runs]
    if [(r["run"],r.get("case","pg")) for r in rows]!=expected:
        raise ValueError("missing or reordered trials")
    for r in rows:
        if r["engine"]!=engine or r["n"]!=n or r["verified"]!=n+BATCH*SERIES:
            raise ValueError("wrong final count")
        ts = r["samples"]
        if [s["seq"] for s in ts]!=list(range(1,SERIES+1)):
            raise ValueError("incomplete samples")
        for s in ts:
            if not 0 < s["ns"] <= s["wall_ns"] or min(s["disk"].values()) < 0:
                raise ValueError(s)
        if engine=="pg":
            if r["interval"]["checkpoints"] or r["checkpoint"]["checkpoints"]!=1:
                raise ValueError("unexpected checkpoint count")
            if not all(s["flushed"]>0 for s in ts) or not sum(s["wal_sync_ms"] for s in ts):
                raise ValueError("missing WAL counters")
            continue
        case = r["case"]
        if "_" in case and r["gap_ns"]<meta["wait"]*1e9:
            raise ValueError("missing post-load delay")
        if bool(sum(s["reused"] for s in ts))!=case.startswith("reuse"):
            raise ValueError("unexpected reuse")
        if bool(sum(s["overlap_ns"] for s in ts))!=(case=="reuse_busy"):
            raise ValueError("unexpected overlap")
        free = 0
        prior = r["loaded"]
        for s in ts:
            t = s["trace"]
            free += s["retired"]+s["slack"]-s["reused"]
            if s["rows"]!=n+BATCH*s["seq"] or s["free_bytes"]!=free or s["pinned"]:
                raise ValueError("row or free space mismatch")
            if s["bytes"]-prior["bytes"]!=s["added"]+s["head_bytes"]-prior["head_bytes"]:
                raise ValueError("file length mismatch")
            if t["old_ranges"]*16+84!=prior["head_bytes"]:
                raise ValueError("wrong initial free list")
            if sum(t[k] for k in PHASES)!=s["ns"] or min(t.values())<0:
                raise ValueError("phase clocks")
            if sum(t[k] for k in PHASES[10:-1])!=sum(s["commit_ns"]):
                raise ValueError("commit clocks")
            prior = s
    return rows


def write(name, rows):
    path = OUT/("latency-"+name+".csv")
    with path.open("w",newline="") as f:
        w = csv.DictWriter(f,fieldnames=rows[0],lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print(path, len(rows))


def distribution(values):
    t = sorted(values)
    return dict(median_ms=median(t)/1e6, p95_ms=t[94]/1e6 if len(t)==100 else None,
                p99_ms=t[98]/1e6 if len(t)==100 else None, max_ms=t[-1]/1e6)


def parts(s):
    t = s["trace"]
    before = sum(t[k] for k in PHASES[:10])
    return {**{k:t[k] for k in PHASES}, "before_flush":before,
            "before_flush_cpu":t["pre_cpu"], "data_sync_cpu":t["data_sync_cpu"],
            "data_sync_non_cpu":t["data_sync"]-t["data_sync_cpu"],
            "transaction_cpu":t["cpu"], "transaction_non_cpu":s["ns"]-t["cpu"]}


def report(nx, pg):
    summary, phases, worst, pairs, wal = [], [], [], [], []
    for case in (*CASES,"pg"):
        runs = pg if case=="pg" else [r for r in nx if r["case"]==case]
        for rs in ([runs[0]],[runs[1]],runs):
            ts = [s for r in rs for s in r["samples"]]
            ident = dict(case=case,run=rs[0]["run"] if len(rs)==1 else "both",samples=len(ts))
            row = dict(**ident, **distribution(s["ns"] for s in ts),
                       first7_median_ms=median(s["ns"] for s in ts if s["seq"]<=7)/1e6,
                       later_median_ms=median(s["ns"] for s in ts if s["seq"]>7)/1e6,
                       above_50_ms=sum(s["ns"]>50e6 for s in ts),
                       verified_per_run=rs[0]["verified"],
                       device_read_bytes=sum(s["disk"]["read_bytes"] for s in ts),
                       device_write_bytes=sum(s["disk"]["write_bytes"] for s in ts))
            if case!="pg":
                row.update(gap_ms=median(r["gap_ns"] for r in rs)/1e6,
                           idle_write_bytes=sum(r["idle"]["write_bytes"] for r in rs),
                           pwrites_median=median(s["trace"]["pwrites"] for s in ts),
                           reused_bytes=sum(s["reused"] for s in ts),
                           growth_bytes=sum(r["samples"][-1]["bytes"]-r["loaded"]["bytes"] for r in rs),
                           data_bytes=sum(s["added"]+s["reused"]-s["slack"] for s in ts),
                           head_bytes=sum(s["head_bytes"] for s in ts),
                           overlapping_calls=sum(s["overlap_ns"]>0 for s in ts))
                if len(rs)==2:
                    values = [parts(s) for s in ts]
                    for k in values[0]:
                        phases.append(dict(case=case,phase=k,**distribution(t[k] for t in values)))
                else:
                    s = max(ts,key=lambda s:s["ns"])
                    worst.append(dict(**ident,seq=s["seq"],total_ms=s["ns"]/1e6,
                                      device_write_bytes=s["disk"]["write_bytes"],
                                      reused_bytes=s["reused"],pwrites=s["trace"]["pwrites"],
                                      **{k+"_ms":v/1e6 for k,v in parts(s).items()}))
            summary.append(row)
    for a,b in [("reuse","reuse_wait"),("append","append_wait"),("reuse","append"),
                ("reuse_wait","append_wait"),("reuse_busy","reuse_wait")]:
        def values(c):
            return {(r["run"],s["seq"]):s for r in nx if r["case"]==c for s in r["samples"]}
        x,y = values(a), values(b)
        if x.keys()!=y.keys() or len(x)!=100:
            raise ValueError("unpaired replay")
        for key in ("total","data_sync","before_flush"):
            def elapsed(s):
                return s["ns"] if key=="total" else parts(s)[key]
            diffs = [elapsed(x[k])-elapsed(y[k]) for k in x]
            pairs.append(dict(left=a,right=b,phase=key,pairs=len(diffs),
                              left_slower=sum(d>0 for d in diffs),**distribution(diffs)))
    for r in pg:
        for label,stats in [("insert", {k:round(sum(s[k] for s in r["samples"]),6) for k in WAL}),
                            ("interval",r["interval"]),("checkpoint",r["checkpoint"])]:
            wal.append(dict(run=r["run"],window=label,
                            checkpoint_ms=stats["ns"]/1e6 if label=="checkpoint" else None,
                            **{k:stats[k] for k in WAL}))
    write("summary",summary)
    write("phases",phases)
    write("worst",worst)
    write("paired",pairs)
    write("wal",wal)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke",action="store_true")
    smoke = parser.parse_args().smoke
    nx, pg = read("nx",smoke), read("pg",smoke)
    if smoke:
        print("verified smoke trials",len(nx),len(pg))
    else:
        report(nx,pg)
