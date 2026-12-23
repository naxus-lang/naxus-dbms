from collections import Counter
from contextlib import closing
import sqlite3
from unittest import TestCase
from unittest.mock import patch

from reports import container_io, decisions, paired
from reports.study import render
from workloads import mixed, writecost as cost


class DecisionTests(TestCase):
    def test_replay(self):
        for ratio, shape in mixed.CASES:
            ops = mixed.trace(ratio, shape, 1)
            self.assertEqual(ops, mixed.trace(ratio, shape, 1))
            if shape == "analytics":
                self.assertEqual(ops, [("group", 0)] * 6)
                continue
            self.assertEqual(len(ops), mixed.BLOCK)
            self.assertTrue(all(k == 0 if kind == "group" else 1 <= k <= mixed.N for kind, k in ops))
            counts = Counter(kind for kind, k in ops)
            reads = mixed.BLOCK * ratio // 100
            self.assertEqual(counts["write"], mixed.BLOCK - reads)
            self.assertEqual(counts["group"], 2 if shape == "mixed" else 0)
            self.assertEqual(counts["detail"], {"detail": reads, "numbers": 0,
                                                 "mixed": (reads - 1) // 5}[shape])

    def test_same_results_after_write(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript("""
                CREATE TABLE articles(id INTEGER PRIMARY KEY, score, revision, body);
                INSERT INTO articles VALUES (1,3,0,'foo'),(2,3,1,'bar');
                CREATE TABLE small AS SELECT id,score,revision FROM articles;
                CREATE TABLE bodies AS SELECT id,body FROM articles;
            """)
            for table, other in [("articles", None), ("small", "bodies")]:
                ops = [("write", "2"), ("numbers", "2"), ("detail", "1"), ("group", "")]
                _, got = mixed.execute(db, mixed.statements(table, other), ops)
                self.assertEqual(got, [1, (2, 3, 2), (1, 3, 0, "foo"), [(3, 2, 3, 2)]])

    def test_key_order_and_trace(self):
        keys = [cost.key_bytes(k) for k in (1, 255, 256, 65535, 65536)]
        self.assertEqual(sorted(keys), keys)
        self.assertTrue(all(len(k) == 8 for k in keys))
        puts, gets, starts = cost.operations(3)
        self.assertEqual((puts, gets, starts), cost.operations(3))
        self.assertEqual(len(puts), cost.COUNT)
        self.assertEqual(len(dict(puts)), cost.COUNT)
        self.assertTrue(all(1 <= k <= cost.N and len(v) == cost.WIDTH for k, v in puts))
        k, v = puts[0]
        self.assertNotEqual(cost.payload(k, 2), v)
        self.assertEqual(len(set(gets)), cost.GETS)
        self.assertEqual(len(starts), cost.RANGES)
        self.assertTrue(all(1 <= k <= cost.N + 1 - cost.SPAN for k in starts))

    @patch("reports.container_io.sp.check_output", return_value="8:1 wbytes=42\n8:2 wbytes=50\n")
    @patch("reports.container_io.sp.run")
    def test_sample_only_test_tables(self, run, output):
        for line in ["lab-io mysql after articles", "lab-io pg before nxk_123456abcdef;"]:
            with self.assertRaises(ValueError):
                container_io.sample(line)
        output.assert_not_called()
        run.assert_not_called()
        self.assertEqual(container_io.sample("lab-io mysql before nxk_123456abcdef"), 92)
        run.assert_not_called()
        self.assertEqual(container_io.sample("lab-io mysql after nxk_123456abcdef"), 92)
        self.assertEqual(run.call_args.kwargs["input"],
                         "FLUSH TABLES nxk_123456abcdef FOR EXPORT; UNLOCK TABLES;\n")
        output.return_value = "8:1 rbytes=42"
        with self.assertRaises(ValueError):
            container_io.sample("lab-io pg after nxk_123456abcdef")

    def test_incomplete_samples(self):
        with self.assertRaises(ValueError):
            decisions.latency([dict(elapsed_ns=11, latency_ns=[10])], 2)
        with self.assertRaises(ValueError):
            decisions.latency([dict(elapsed_ns=9, latency_ns=[5, 5])], 2)
        for mode in ("mixed", "writecost"):
            marks = [[i, i, i, i] for i in range(-1, 7)]
            marks[1][1] += 2_000_000_000
            self.assertIn("再測定", render(dict(mode=mode, rows=100000, rounds=6, warmup=1, marks_ns=marks)))

    def test_paired_layouts(self):
        engines = {}
        for idx, name in enumerate(mixed.ENGINES):
            samples = {}
            for ratio, shape in mixed.CASES:
                n = 6 if shape == "analytics" else mixed.BLOCK
                samples[f"{ratio}_{shape}"] = [dict(elapsed_ns=(idx+1)*10**6, latency_ns=[1]*n)
                                              for _ in range(mixed.ROUNDS)]
            engines[name] = dict(before=mixed.N, after=mixed.N, samples=samples, settings={})
        a = dict(mode="mixed", rows=mixed.N, warmup=1, rounds=mixed.ROUNDS, engines=engines,
                 commits_per_layout=13860, marks_ns=[[i, i, i, i] for i in range(-1, 7)])
        b = dict(a, marks_ns=[[i, i+1, i+1, i+1] for i in range(-1, 7)])
        self.assertIn("1.00 / 1.00 | 2.00 / 2.00 | 3.00 / 3.00 | 12/12", list(paired.compare(a, b))[2])
        with self.assertRaises(ValueError):
            list(paired.compare(a, a))
        engines["row"]["samples"]["100_analytics"].pop()
        with self.assertRaises(ValueError):
            list(paired.compare(a, b))

    def test_cost_report(self):
        def case(batch):
            n = cost.COUNT // batch
            return dict(elapsed_ns=n, latency_ns=[1]*n, get_ns=[1]*cost.GETS, range_ns=[1]*cost.RANGES,
                        capacity=1, counters=dict(log=1, syncs=n), io_bytes=2*cost.COUNT*cost.WIDTH)
        engines = {name: dict(before=cost.N, after=cost.N, initial_size=1, settings={},
                              samples={str(b): [case(b) for _ in range(cost.ROUNDS)] for b in cost.BATCHES})
                   for name in cost.ENGINES}
        data = dict(rows=cost.N, rounds=cost.ROUNDS, count=cost.COUNT, warmup=1, width=cost.WIDTH, engines=engines)
        self.assertIn("| 2.00 |", decisions.writecost(data)[-1])
        data.update(mode="writecost", marks_ns=[[i, i, i, i] for i in range(-1, 7)])
        other = dict(data, reverse=True, marks_ns=[[i, i+1, i+1, i+1] for i in range(-1, 7)])
        self.assertIn("2.00 / 2.00 | 2.00", "\n".join(paired.compare(data, other)))
        with self.assertRaises(ValueError):
            list(paired.compare(other, data))
        engines["rocks"]["samples"]["64"][0]["counters"]["syncs"] -= 1
        with self.assertRaises(ValueError):
            decisions.writecost(data)
