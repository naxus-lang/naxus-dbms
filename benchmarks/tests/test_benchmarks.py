from copy import deepcopy
from unittest import TestCase
from unittest.mock import patch

from datasets.articles import BODY, N, REVISION, TOTAL, check_articles, table_name
from reports.render import render
from workloads import analytics, common, transactions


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
