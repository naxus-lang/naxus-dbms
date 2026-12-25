"""Subdivide launch_ns on a private diagnostic build of the current KV service."""
import csv
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from research.storage.kv_attribution import OUT, ROOT, build, native_trial, workload


def instrument(root):
    shutil.copytree(ROOT/"src", root/"src")
    shutil.copy(ROOT/"naxus.toml", root)
    shutil.copytree(ROOT/"examples", root/"examples")

    def patch(name, old, new):
        path = root/name
        s = path.read_text()
        if s.count(old) != 1:
            raise RuntimeError((name, old))
        path.write_text(s.replace(old,new))

    patch("src/platform/common/io.c", "static unsigned char *encode_extents(", """static U sort_begin, sort_end, map_end, seal_end;
static unsigned char *encode_extents(""")
    patch("src/platform/common/io.c","    if (count > original) qsort", """    sort_begin = sync_clock();
    if (count > original) qsort""")
    patch("src/platform/common/io.c","    U prefix = PREFIX+(seq ?", """    sort_end = sync_clock();
    U prefix = PREFIX+(seq ?""")
    patch("src/engine/wal/wal-pages.h", "    // Restore exactly", """    map_end = wal_clock();
    // Restore exactly""")
    patch("src/engine/wal/tree-wal.h","    seal_generation(active);","""    seal_generation(active);
    seal_end = wal_clock();""")
    patch("src/engine/wal/tree-wal.h", '    fprintf(stderr,"{\\"mode\\":%llu,', '''    fprintf(stderr,"{\\"sort\\":%llu,\\"merge\\":%llu,\\"restore\\":%llu,\\"mode\\":%llu,''')
    patch("src/engine/wal/tree-wal.h", ",mode,rows,height,times.start,", """,
            times.launch ? sort_end-sort_begin : 0, times.launch ? map_end-sort_end : 0,
            times.launch ? seal_end-map_end : 0, mode,rows,height,times.start,""")
    build(ROOT/".work/sdk", project=root, source=root)


def main():
    records = []
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        instrument(root)
        for run in range(8):
            d = native_trial(100000,1+run%2,"elastic",workload,service="wal-elastic",
                             binary=root/"out/release/kv-bulk")
            for x in d["samples"]:
                if x["launch_ns"]:
                    parts = {k:x[k] for k in ("sort","merge","restore")}
                    other = x["launch_ns"]-sum(parts.values())
                    if other < 0:
                        raise ValueError(x)
                    records.append(dict(run=run+1,op=x["op"],seq=x["seq"],total_ns=x["ns"],
                                        launch_ns=x["launch_ns"],**parts,other_ns=other))
    OUT.mkdir(parents=True,exist_ok=True)
    with (OUT/"cut.csv").open("w",newline="") as f:
        w = csv.DictWriter(f,records[0],lineterminator="\n")
        w.writeheader()
        w.writerows(records)


if __name__=="__main__":
    main()
