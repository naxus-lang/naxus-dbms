"""Check the small-table regression signal on six further pairs of inputs."""
import csv
import json
from research.storage.ingest_probe import OUT, OPS, SIZES, measure, stats


def main():
    folder = OUT/"small"
    folder.mkdir(exist_ok=True,parents=True)
    n = min(SIZES)
    variants = ("before", "mapped")
    samples = {(v,op):[] for v in variants for op in OPS}
    records = []
    for run in range(3,9):
        for label in variants[::1 if run%2 else -1]:
            measure(label,n,run,OUT/"before" if label=="before" else None,folder)
            d = json.loads((folder/f"{label}-{n}-{run}.json").read_text())
            for op in OPS:
                group = [x["ns"] for x in d["samples"] if x["op"]==op]
                samples[label,op].extend(group)
                records.append(dict(run=run,variant=label,operation=op,**stats(group)))
    for (label,op),values in samples.items():
        records.append(dict(run="all",variant=label,operation=op,**stats(values)))
    with (folder/"ingest-small.csv").open("w",newline="") as stream:
        writer = csv.DictWriter(stream,records[0].keys(),lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


if __name__=="__main__":
    main()
