"""Validate balanced repeated measurements and produce the tables used in docs."""
from collections import Counter
import csv
import json
from pathlib import Path
from statistics import median, quantiles
import sys

from check import TASKS, eq, keys

ENGINES = ("row", "column", "pg", "duck")


def update_pages(n, wide, seed, column, page_size):
    # Count distinct virtual pages addressed by five int32 stores per key.
    # Does not measure physical I/O, writeback, or the number of page faults.
    row_bytes = 32 + 512*wide
    return len({(4096 + ((i-1+col*n)*4 if column else (i-1)*row_bytes+col*4)) // page_size
                for i in keys(n, seed) for col in range(3, 8)})


def summarize(folder):
    rows = []
    for n in (100_000, 1_000_000, 10_000_000):
        for wide in (0, 1):
            tag = folder/f"{n}-{wide}"
            data = json.loads(tag.with_suffix(".json").read_text())
            eq((data["n"], data["wide"]), (n, wide))
            eq(data["sizes"]["row"], 4096+(36+wide*512)*n)
            eq(data["sizes"]["row"], data["sizes"]["column"])
            with tag.with_suffix(".csv").open() as f:
                samples = list(csv.DictReader(f))
            trials = max(int(x["trial"]) for x in samples)+1
            if trials < 8 or trials % 8:
                raise ValueError("use full blocks of eight measured rounds")
            eq(len(samples), (trials+2)*len(TASKS)*len(ENGINES))
            # Each round must contain each position exactly once per task.
            eq(Counter((x["task"], int(x["trial"]), int(x["position"])) for x in samples),
               Counter((task, r, p) for task in TASKS for r in range(-2, trials) for p in range(4)))
            for task in TASKS:
                runs = {e: [] for e in ENGINES}
                for engine in ENGINES:
                    group = sorted([x for x in samples if x["engine"] == engine and x["task"] == task],
                                   key=lambda x: int(x["trial"]))
                    eq([int(x["trial"]) for x in group], list(range(-2, trials)))
                    eq(Counter(int(x["position"]) for x in group[2:]), {i: trials//4 for i in range(4)})
                    for x in group:
                        trial = int(x["trial"])
                        eq((int(x["n"]), int(x["wide"]), int(x["seed"])),
                           (n, wide, ((trial+2)*37271+1234) % n))
                        if int(x["ns"]) <= 0:
                            raise ValueError(x)
                        if trial >= 0:
                            runs[engine].append(int(x["ns"]))
                record = dict(rows=n, body_bytes=wide*512, task=task, trials=trials)
                for engine, times in runs.items():
                    q1, _, q3 = quantiles(times, n=4, method="inclusive")
                    for key, val in zip(("p25", "median", "p75"), (q1, median(times), q3)):
                        record[f"{engine}_{key}_ms"] = f"{val/1e6:.7f}"
                pairs = list(zip(runs["row"], runs["column"]))
                record["row_faster"] = sum(a < b for a, b in pairs)
                record["column_faster"] = sum(b < a for a, b in pairs)
                record["equal"] = sum(a == b for a, b in pairs)
                record["row_over_column"] = f'{median(runs["row"])/median(runs["column"]):.4f}'
                for e in ("row", "column"):
                    record[e+"_update_pages"] = ""
                    if task == "update":
                        record[e+"_update_pages"] = median(
                            update_pages(n, wide, ((r+2)*37271+1234) % n, e == "column",
                                         data["page_size"]) for r in range(trials))
                rows.append(record)
    return rows


if __name__ == "__main__":
    records = summarize(Path(sys.argv[1]))
    out = csv.DictWriter(sys.stdout, records[0].keys(), lineterminator="\n")
    out.writeheader()
    out.writerows(records)
