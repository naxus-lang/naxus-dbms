from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

from datasets.articles import SIZES
from datasets.messages import MARKER, body, record
from reports.study import excluded_rounds, render
from workloads import joins, textscan, writers


class StudyTests(TestCase):
    def test_paired_clock_filter(self):
        second = 1_000_000_000
        marks = [[i, (i + (300 if i >= 1 else 0)) * second, i * second,
                  (i + (300 if i >= 3 else 0)) * second] for i in range(-2, 5)]
        self.assertEqual(excluded_rounds(marks, 2, 4), [0, 2])
        with self.assertRaises(ValueError):
            excluded_rounds(marks[:-1], 2, 4)
        raw = {"q": [second, 2000000, second, 4000000]}
        engine = dict(internal_ns=raw, samples_ns=raw, internal_median_ms={"q": 502},
                      median_ms={"q": 502})
        data = dict(mode="text", marks_ns=marks, warmup=2, rounds=4,
                    rows=100000, engines={"pg": engine}, queries={"q": "test"})
        self.assertIn("| 3.0000 | 3.0000 |", render(data))
        self.assertEqual(len(raw["q"]), 4)
        data["mode"] = "writers"
        self.assertIn("再測定", render(data))

    def test_join_rewrites(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE dim(code INTEGER PRIMARY KEY, band INTEGER, factor INTEGER)")
            db.executemany("INSERT INTO dim VALUES (?,?,?)", joins.LOOKUP)
            db.execute("CREATE TABLE articles(id INTEGER, score INTEGER)")
            for n in (1, 96, 97, 98, 1000):
                db.execute("DELETE FROM articles")
                db.executemany("INSERT INTO articles VALUES (?,?)", ((i, i % 97) for i in range(1, n+1)))
                for sql, expected in joins.queries("articles", "dim", n).values():
                    self.assertEqual(db.execute(sql).fetchall(), expected)
        for n in SIZES:
            expected = joins.queries("articles", "dim", n)["direct"][1]
            self.assertEqual(sum(r[1] for r in expected), n)
            self.assertEqual(sum(r[3] for r in expected), n*(n+1)//2)

    def test_text_distribution_and_queries(self):
        with TemporaryDirectory() as tmp, closing(sqlite3.connect(":memory:")) as db:
            files = {}
            n = 1000
            for kind in textscan.KINDS:
                path = Path(tmp) / kind
                files[kind] = textscan.generate(path, n, kind == "varied")
                rows = [r for block in textscan.batches(path, 97) for r in block]
                self.assertEqual(rows, [record(i, kind == "varied") for i in range(1, n+1)])
                self.assertEqual(len(set(r[-1] for r in rows)), n if kind == "varied" else 2)
                self.assertEqual({len(r[-1].encode("ascii")) for r in rows}, {512})
                self.assertEqual([r[0] for r in rows if MARKER in r[-1]], list(range(3, n+1, 20)))
                db.execute(f"CREATE TABLE {kind}(id,published,score,revision,body)")
                db.executemany(f"INSERT INTO {kind} VALUES (?,?,?,?,?)", rows)
            self.assertLess(files["fixed"]["deflate_bytes"], files["varied"]["deflate_bytes"])
            for sql, expected in textscan.queries({k: k for k in files}, n).values():
                self.assertEqual(db.execute(sql).fetchall(), expected)
            self.assertEqual(len(body(1_000_000, True)), 512)

    def test_writer_distribution_and_percentiles(self):
        for clients, mode in writers.CASES:
            keys = writers.targets(clients, mode)
            self.assertEqual(len(keys), clients)
            self.assertEqual(len(set(keys)), clients if mode == "separate" else 1)
            self.assertTrue(all(1 <= key <= 8000 for key in keys))
            self.assertEqual(writers.REQUESTS % clients, 0)
        data = [{"elapsed_ns": 1_000_000_000, "latency_ns": [1_000_000]*240 + [2_000_000]*16}
                for _ in range(writers.ROUNDS)]
        self.assertEqual(writers.summarize(data), {"tps": 256, "p50_ms": 1, "p95_ms": 2})
        with self.assertRaises(ValueError):
            writers.summarize(data[:-1])
        data[0]["latency_ns"][0] = 0
        with self.assertRaises(ValueError):
            writers.summarize(data)

    def test_missing_or_corrupt_text_is_rejected(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.csv"
            textscan.generate(path, 2, True)
            good = [record(1, True), record(2, True)]
            db = Mock()
            db.read.side_effect = [[(2,)], good]
            self.assertEqual(textscan.verify(db, "notes", path, 2), 2)
            for bad in (good[:1], good[::-1], [good[0], record(2, False)]):
                db.read.side_effect = [[(2,)], bad]
                with self.assertRaises(ValueError):
                    textscan.verify(db, "notes", path, 2)
