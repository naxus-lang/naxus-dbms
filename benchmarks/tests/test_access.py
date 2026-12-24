"""Offline checks for the M29.2 SQL workloads and sample validation."""
from contextlib import redirect_stdout
from io import StringIO
import unittest

from workloads import access as a, body_access as b


class AccessTest(unittest.TestCase):
    def test_distribution(self):
        ids = {(i*7919) % a.ROWS for i in range(a.ROWS)}
        self.assertEqual(ids, set(range(a.ROWS)))
        for n in a.COUNTS:
            self.assertEqual(a.expected(n, "score")[:2], a.expected(n, "body")[:2])
            self.assertEqual(a.expected(n, "body")[2], sum(ord(chr(65+i % 26)) for i in range(n)))

    def test_plans_and_missing_samples(self):
        data = []
        for trial in range(2):
            for n in a.COUNTS:
                for layout in a.LAYOUTS:
                    sql, order = a.script(n, layout, trial)
                    self.assertEqual(sql.count("EXPLAIN "), len(order))
                    self.assertIn("CREATE TEMP TABLE", sql)
                    samples = [[i, q, mode, "Index Scan" if mode == "index" else "Seq Scan",
                                2.0, 1, 0] for i, q, mode in order if i >= 0]
                    data.append(dict(n=n, trial=trial, layout=layout, version="test", heap=1,
                                     index=1, total=2, pages=1, samples=samples))
        with redirect_stdout(StringIO()):
            a.report(data)
        samples.pop()
        with self.assertRaises(ValueError):
            a.report(data)
        samples[0][3] = "Seq Scan" if samples[0][2] == "index" else "Index Scan"
        samples.append(samples[0])
        with self.assertRaises(ValueError):
            a.report(data)

    def test_body_read_and_scan_counts(self):
        trials = []
        for t in range(2):
            samples = [[i, r, s, seed, layout, 1.0, b.expected(r, s, seed), 4*r]
                       for i, r, s, seed, layout in b.schedule(t)]
            trials.append(dict(before=[a.ROWS, 0, 0], after=[a.ROWS, 7200, 0], samples=samples))
        with redirect_stdout(StringIO()):
            b.report(trials)
        trials[0]["samples"][0][-1] += 1
        with self.assertRaises(ValueError):
            b.report(trials)
        self.assertEqual(b.expected(0, 4, 0)-b.expected(0, 0, 0), 4*b.TOTAL)
        self.assertGreater(b.expected(100, 0, 0), b.expected(20, 0, 0))
