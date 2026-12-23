from copy import deepcopy
from contextlib import closing
import sqlite3
from unittest import TestCase
from unittest.mock import patch

from datasets.articles import BODY, N, REVISION, SIZES, TOTAL, check_articles, grouped, table_name, totals
from reports.render import render, render_scale
from workloads import analytics, common, scale, transactions


class DatasetTests(TestCase):
    def test_table_names(self):
        self.assertEqual(table_name("art_0123456789"), "art_0123456789")
        for bad in ("", "ART_0123456789", "../art_0123456789", "art_0123456789;"):
            with self.assertRaises(ValueError):
                table_name(bad)

    def test_full_rows_and_corruption(self):
        def generate():
            for i in range(1, 100001):
                yield (i, int(i % 1000 == 0), i % 97, 12 if i == 42 else 0, BODY)
        self.assertEqual(check_articles(generate()), N)
        for records in ([], [(1, 0, 1, 0, BODY)], [(1, 0, 1, 1, BODY)], [(1, 0, 1, 0, "x")]):
            with self.assertRaises(ValueError):
                check_articles(records)

    def test_reference_aggregates(self):
        cases = analytics.queries("article")
        self.assertEqual(cases["range"][1], [(1000, sum(i % 97 for i in range(1001, 2001)))])
        groups = cases["group"][1]
        self.assertEqual(len(groups), 97)
        self.assertEqual(sum(row[1] for row in groups), 100000)
        self.assertEqual(sum(row[2] for row in groups), 100)
        self.assertEqual(sum(row[3] for row in groups), 5000050000)
        self.assertEqual(sum(row[0]*row[1] for row in groups), TOTAL)
        self.assertEqual(cases["rare"][1][0][1] + cases["common"][1][0][1], TOTAL)
        self.assertEqual(REVISION, 1 + common.WARMUP + transactions.ROUNDS)

    def test_scaled_reference(self):
        for n in (*SIZES, 96, 97, 98, 999, 1000, 1001):
            cases = analytics.queries("article", n)
            groups = cases["group"][1]
            self.assertEqual(sum(g[1] for g in groups), n)
            self.assertEqual(sum(g[2] for g in groups), n // 1000)
            self.assertEqual(sum(g[3] for g in groups), n * (n + 1) // 2)
            self.assertEqual(cases["rare"][1], [(n // 1000, sum(g[0]*g[2] for g in groups))])
            self.assertEqual(cases["common"][1], [(n - n // 1000, sum(g[0]*(g[1]-g[2]) for g in groups))])
        self.assertEqual(grouped(98)[1], (1, 2, 0, 99))
        self.assertEqual(totals(1001), (sum(i % 97 for i in range(1, 1002)), 1000 % 97))

    def test_reject_duplicate_missing_or_corrupt_rows(self):
        class Engine:
            name = "duckdb"
            table = "art_0123456789"

            def read(self, sql):
                return [self.result]

        engine = Engine()
        for result in [(N, 1, N, N-1, 0), (N, 1, N, N, 1), (N, 2, N+1, N, 0), (N-1, 1, N, N-1, 0)]:
            engine.result = result
            with self.assertRaises(ValueError):
                scale.verify(engine, N)

    def test_verification_query_checks_each_column(self):
        # Exercise the portable SQL case expression without a running server.
        with closing(sqlite3.connect(":memory:")) as db:
            db.create_function("mod", 2, lambda x, y: x % y)
            db.create_function("repeat", 2, lambda s, n: s * n)
            db.execute("CREATE TABLE articles(id INTEGER, published INTEGER, score INTEGER, revision INTEGER, body TEXT)")
            db.executemany("INSERT INTO articles VALUES (?, ?, ?, ?, ?)",
                           [(42, 0, 42, REVISION, BODY), (1000, 1, 1000 % 97, 0, BODY)])
            sql = scale.verification_sql("duckdb", "articles")
            self.assertEqual(db.execute(sql).fetchone(), (2, 42, 1000, 2, 0))
            db.commit()
            for column, value in (("published", 1), ("score", 0), ("revision", 0),
                                  ("body", "A" + BODY[1:]), ("body", None)):
                db.execute(f"UPDATE articles SET {column}=? WHERE id=42", (value,))
                self.assertEqual(db.execute(sql).fetchone()[-1], 1)
                db.rollback()


class ClockTests(TestCase):
    def test_rotation_and_separate_samples(self):
        calls = []

        class Fake:
            method = "test"

            def __init__(self, key):
                self.key = key

            def read(self, sql):
                calls.append(self.key + "C")
                return [(1,)]

            def internal(self, sql, expected):
                calls.append(self.key + "I")
                return 7

        with patch("workloads.common.time.perf_counter_ns", side_effect=range(16)):
            result = common.measure({x: Fake(x) for x in "ab"},
                                    lambda i: {"case": ("select", [(1,)])}, 2, paired=True)
        self.assertEqual(calls, ["aC", "aI", "bC", "bI", "bI", "bC", "aI", "aC"] * 2)
        self.assertEqual(result["a"]["samples_ns"]["case"], [1, 1])
        self.assertEqual(result["b"]["internal_ns"]["case"], [7, 7])

    def test_incorrect_result_fails_during_warmup(self):
        with self.assertRaises(ValueError):
            common.measure({"bad": type("Bad", (), {"read": lambda self, sql: []})()},
                           lambda i: {"case": ("select", [(1,)])}, 1)


class ReportTests(TestCase):
    def setUp(self):
        cases = ("range", "rare", "common", "group")
        self.data = dict(schema=1, dataset="articles-v1", mode="internal", rows=N,
                         warmup=2, rounds=10, platform="test", drivers={}, python="3",
                         table="art_0123456789", engines={}, queries={k: "select" for k in cases})
        for name in ("pg", "mysql", "oracle", "clickhouse", "duckdb"):
            self.data["engines"][name] = dict(
                settings={"version": "test"}, verified_rows=N, internal_method="test",
                samples_ns={k: [1000000, 3000000]*5 for k in cases}, median_ms=dict.fromkeys(cases, 2),
                internal_ns={k: [1000000]*10 for k in cases}, internal_median_ms=dict.fromkeys(cases, 1))

    def test_baseline(self):
        current = deepcopy(self.data)
        current["engines"]["pg"]["samples_ns"]["rare"] = [2000000, 3000000]*5
        current["engines"]["pg"]["median_ms"]["rare"] = 2.5
        text = render(current, self.data)
        self.assertIn("+25.0%", text)
        self.assertIn("DB 内部", text)

    def test_scale_labels_and_verification(self):
        series = []
        for n in SIZES:
            data = deepcopy(self.data)
            data.update(mode="scale", rows=n)
            for engine in data["engines"].values():
                engine.update(verified_rows=n, verification={"sql": "select", "counts": [n, 1, n, n, 0]})
            text = render(data)
            self.assertIn(f"公開 {n // 1000:,} 件", text)
            self.assertIn(f"非公開 {n - n // 1000:,} 件", text)
            self.assertIn("DB 内部", text)
            if series:
                with self.assertRaises(ValueError):
                    render(data, series[-1])
            series.append(deepcopy(data))
            data["engines"]["pg"]["verification"]["counts"][-1] = 1
            with self.assertRaises(ValueError):
                render(data)
        text = render_scale(series)
        self.assertIn("2.0000 | 2.0000 | 2.0000 | 1.00 倍 | 1.0000〜3.0000", text)
        self.assertIn("1.0000 | 1.0000 | 1.0000 | 1.00 倍 | 1.0000〜1.0000", text)
        for invalid in (series[:2], series[::-1], [self.data, *series[1:]]):
            with self.assertRaises(ValueError):
                render_scale(invalid)
        changed = deepcopy(series)
        changed[1]["engines"]["pg"]["verification"]["sql"] = "other"
        with self.assertRaises(ValueError):
            render_scale(changed)
        changed = deepcopy(series)
        changed[2]["queries"]["common"] = "other"
        with self.assertRaises(ValueError):
            render_scale(changed)

    def test_reject_incompatible_or_incomplete_results(self):
        for change in ({"verified_rows": 0}, {"internal_method": "other"},
                       {"settings": {"version": "different"}}, {"median_ms": {}}):
            changed = deepcopy(self.data)
            changed["engines"]["pg"].update(change)
            with self.assertRaises(ValueError):
                render(changed, self.data)
        for samples in ([1000000], [0, 4000000]*5, [1000000]*10):
            changed = deepcopy(self.data)
            changed["engines"]["pg"]["samples_ns"]["range"] = samples
            with self.assertRaises(ValueError):
                render(changed)
