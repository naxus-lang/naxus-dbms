"""Validate every observation before exporting summaries of the public-score probe."""
import csv
import json
from pathlib import Path
import re
from statistics import median, quantiles
import sys

from check import eq
from public_probe import BATCH, CLIENT, INTERNAL, LAYOUTS, SIZES, WARMUP, rotate


def report(folder):
    for n in SIZES:
        for wide in (0, 1):
            tag = folder/f"{n}-{wide}"
            with tag.with_suffix(".csv").open() as stream:
                data = list(csv.DictReader(stream))
            meta = json.loads(tag.with_suffix(".json").read_text())
            eq((meta["n"], meta["wide"]), (n, wide))
            ids = range(1000, n+1, 1000)
            expected = sum(i % 97 for i in ids)
            for name in LAYOUTS:
                eq(meta[name]["entries"], len(ids))
                eq(meta[name]["base_bytes"], 4096+n*(36+wide*512))
                eq(meta[name]["extra_bytes"], len(ids)*8+16)
            trials = max(int(x["trial"]) for x in data)+1
            if trials < 24 or trials % 24:
                raise ValueError("expected complete blocks of 24 measured rounds")
            by_key = {(x["phase"], x["timer"], int(x["trial"]), x["engine"]): x for x in data}
            eq(len(by_key), len(data))
            eq(len(data), 2*(trials+WARMUP)*(len(INTERNAL)+len(CLIENT)))
            for phase in ("base", "extra"):
                info = meta[phase]
                plan = json.loads(info["pg"])[0]["Plan"]["Plans"][0]
                eq(plan["Actual Rows"] * plan["Actual Loops"], len(ids))
                scan = re.search(r"Type: ([A-Za-z ]+Scan)", info["duck"])
                for timer, engines in (("internal", INTERNAL), ("client", CLIENT)):
                    measured = {e: [] for e in engines}
                    for r in range(-WARMUP, trials):
                        for pos, e in enumerate(rotate(engines, r)):
                            x = by_key[phase, timer, r, e]
                            eq((int(x["n"]), int(x["wide"]), int(x["pos"])), (n, wide, pos))
                            calls = BATCH if e.endswith("_index") else 1
                            eq((int(x["calls"]), int(x["result"])), (calls, calls*expected))
                            if int(x["ns"]) <= 0:
                                raise ValueError(x)
                            if r >= 0:
                                measured[e].append(int(x["ns"])/calls/1000)
                    names = LAYOUTS if timer == "client" else ("row_index", "column_index")
                    both = sum(max(a, b) < min(c, d) for a, b, c, d in
                               zip(*(measured[e] for e in (*names, "pg", "duck"))))
                    for e in engines:
                        times = measured[e]
                        q1, _, q3 = quantiles(times, n=4, method="inclusive")
                        layout = e.split("_")[0]
                        indexed = layout in LAYOUTS and not e.endswith("_scan")
                        row = dict(rows=n, body_bytes=512*wide, sql_indexes=phase,
                                   timer=timer, engine=e, trials=trials, public_rows=len(ids),
                                   score_sum=expected, calls_per_trial=BATCH if e.endswith("_index") else 1,
                                   p25_us=f"{q1:.6f}", median_us=f"{median(times):.6f}",
                                   p75_us=f"{q3:.6f}", faster_than_both="", both_layouts_faster=both, plan="",
                                   index_bytes="", build_ms="")
                        if indexed:
                            row["faster_than_both"] = sum(a < min(b, c) for a,b,c in
                                                          zip(times, measured["pg"], measured["duck"]))
                            row["plan"] = "partial covering"
                            row["index_bytes"] = meta[layout]["extra_bytes"]
                            row["build_ms"] = f'{meta[layout]["build_ns"]/1e6:.6f}'
                        elif e == "pg":
                            row["plan"] = plan["Node Type"]+" "+plan.get("Index Name", "")
                            if phase == "extra":
                                row["index_bytes"] = info["partial_bytes"]
                        elif e == "duck":
                            row["plan"] = scan.group(1) if scan else "see EXPLAIN ANALYZE"
                        else:
                            row["plan"] = "full scan"
                        yield row


if __name__ == "__main__":
    rows = list(report(Path(sys.argv[1])))
    writer = csv.DictWriter(sys.stdout, rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
