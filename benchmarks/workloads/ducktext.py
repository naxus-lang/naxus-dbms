"""Separate changing the seven-digit ID from changing the rest of the note."""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from datasets.articles import check
from drivers.duckdb import DuckDB
from workloads.common import WARMUP, mark_round, measure, rotate
from workloads.textscan import generate, queries

ROWS = 100_000
ROUNDS = 12


class TextDatabase(DuckDB):
    def __init__(self, path):
        self.db = duckdb.connect(str(path), config={"threads": 2, "memory_limit": "2GB"})


def run():
    names = {k: k for k in ("fixed", "numbered", "varied")}
    cases = {k: v for k, v in queries(names, ROWS).items() if k.startswith("search_")}
    with TemporaryDirectory(dir="/data") as tmp:
        engine = TextDatabase(Path(tmp) / "extra.duckdb")
        with closing(engine.db) as db:
            counts = {}
            for name in names:
                file = Path(tmp) / (name + ".csv")
                if name == "numbered":
                    with (Path(tmp) / "fixed.csv").open() as src, file.open("w") as out:
                        for i, line in enumerate(src, 1):
                            out.write(line.replace("Report 0000000", f"Report {i:07d}", 1))
                else:
                    generate(file, ROWS, name == "varied")
                db.execute(f"""CREATE TABLE {name}(id INTEGER, published INTEGER, score INTEGER,
                               revision INTEGER, body VARCHAR)""")
                db.execute(f"COPY {name} FROM '{file}' (FORMAT CSV, HEADER FALSE)")
                db.execute("CHECKPOINT")
                r = db.execute(f"""SELECT COUNT(*), COUNT(DISTINCT body), min(length(body)),
                                    max(length(body)) FROM {name}""").fetchone()
                check(r, (ROWS, 2 if name == "fixed" else ROWS, 512, 512))
                counts[name] = [r, engine.read(f"""SELECT compression,sum(count)
                    FROM pragma_storage_info('{name}') WHERE column_name='body'
                    AND segment_type='VARCHAR' GROUP BY compression""")]
            check(engine.read("""SELECT COUNT(*) FROM numbered n JOIN fixed f USING(id)
                WHERE n.body = 'Report ' || lpad(n.id::VARCHAR,7,'0') || substring(f.body,15)"""),
                [(ROWS,)])
            result = measure({"duckdb": engine}, lambda i: {k: cases[k] for k in rotate(cases, i)},
                             ROUNDS, paired=True, on_round=mark_round)
            mark_round(ROUNDS)
            return dict(mode="ducktext", counts=counts, engines=result, rounds=ROUNDS,
                        rows=ROWS, version=duckdb.__version__, warmup=WARMUP,
                        queries={k: q for k, (q, _) in cases.items()})


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
