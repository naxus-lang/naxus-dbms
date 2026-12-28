"""Check product boundaries and load the DBMS test/measurement entry points."""
import importlib
from pathlib import Path
import re
import unittest

from tools.build.build import ROOT


class Layout(unittest.TestCase):
    def test_regression_plan(self):
        from tests.run_all import commands, coverage

        self.assertGreater(coverage(), 0)
        plan = [cmd for _, cmd in commands(Path("."))]
        self.assertIn(("unittest", "discover", "-s", "tests"), [cmd[-4:] for cmd in plan])
        self.assertTrue(any("tests.server.check_sql_compat" in cmd and
                            len(cmd[cmd.index("tests.server.check_sql_compat")+1:]) == 6 for cmd in plan))

    def test_regression_failure_survives_later_success(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from subprocess import CompletedProcess
        from tempfile import TemporaryDirectory
        from unittest.mock import patch
        from tests.run_all import commands, execute

        jobs = list(commands(ROOT, "benchmark"))
        results = [CompletedProcess(cmd, int(i == 0)) for i, (_, cmd) in enumerate(jobs)]
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()), \
                patch("tests.run_all.sp.run", side_effect=results) as run:
            self.assertEqual(execute(Path(tmp), jobs), 1)
            self.assertEqual(run.call_count, len(jobs))
            self.assertEqual(len(list(Path(tmp).glob("*.log"))), len(jobs))

    def test_product(self):
        self.assertFalse((ROOT/"bulk").exists())
        for base in ("engine", "server", "client", "protocol", "platform", "cli"):
            self.assertTrue((ROOT/"src"/base).is_dir(), base)
        for path in (ROOT/"src").rglob("*"):
            if not path.is_file():
                continue
            with self.subTest(path=path):
                self.assertNotIn(path.suffix, {".py", ".pyc"})
                if path.suffix in {".h", ".c", ".nx"}:
                    text = path.read_text()
                    self.assertNotRegex(text, r"""(?:#include "|from ')[^"'\n]*(research|tests|tools|benchmarks)/""")
                    for name in re.findall(r"from '([.][^']+)'", text):
                        self.assertTrue((path.parent/name).is_file(), name)

    def test_modules(self):
        # Drivers for other DBMSs and the original probe projects have their
        # own dependencies. Check the integrated DBMS commands without running them.
        for folder in ("tools", "tests", "research/cache", "research/experiments",
                       "research/wal", "research/storage"):
            for p in (ROOT/folder).rglob("*.py"):
                if p.name != "__init__.py" and p.resolve() != Path(__file__).resolve():
                    with self.subTest(path=p):
                        importlib.import_module(".".join(p.relative_to(ROOT).with_suffix("").parts))
        for module in set(re.findall(r"-m (benchmarks\.workloads\.\w+)", (ROOT/"README.md").read_text())):
            importlib.import_module(module)


if __name__ == "__main__":
    unittest.main()
